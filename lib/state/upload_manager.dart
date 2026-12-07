import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:dio/dio.dart';
import 'package:flutter/foundation.dart';

import '../api/quark_client.dart';
import '../api/quark_models.dart';
import '../core/notify/upload_notifier.dart';
import '../state/app_state.dart';
import '../utils/app_logger.dart';
import '../utils/mime.dart';
import '../utils/upload_picker.dart';

enum UploadStatus { pending, uploading, paused, done, failed, canceled }

enum UploadStage { queued, hashing, uploading, merging }

class UploadTask {
  final String id;
  final String fileName;
  final String localPath;
  int size;

  /// 文件夹上传时的相对目录（'' 为根；普通文件上传恒为空）
  final String relDir;

  /// 仅创建空文件夹的任务
  final bool isDirOnly;

  UploadStatus status;
  UploadStage stage;
  int uploadedBytes;
  double speed;
  String? error;
  final DateTime createdAt;
  bool cancelRequested = false;
  CancelToken? cancelToken;

  /// 是否处于「暂停」状态（区别于用户「取消」：暂停保留进度可续传）
  bool paused = false;

  // ---- 断点续传（暂停/继续）状态：仅在暂停后恢复时使用 ----
  /// 已成功上传分片的 ETag（按 1-based 分片号顺序）
  final List<String> etags = [];
  String? md5Hex;
  String? sha1Hex;

  /// 预申请得到的上传会话（保存以便续传复用 uploadId）
  QuarkUploadSession? session;
  int partSize = 0;

  /// 下一个待上传的分片号（1-based）
  int nextPartNumber = 1;

  /// 是否已完成哈希计算（暂停在哈希阶段时置 false，恢复需重算）
  bool hashingDone = false;

  // 速度采样用（仅管理器中读写）
  int lastSampleBytes = 0;
  DateTime lastSampleTs = DateTime.now();

  UploadTask({
    required this.id,
    required this.fileName,
    required this.localPath,
    required this.size,
    this.relDir = '',
    this.isDirOnly = false,
    this.status = UploadStatus.pending,
    this.stage = UploadStage.queued,
    this.uploadedBytes = 0,
    this.speed = 0,
    this.error,
    DateTime? createdAt,
  }) : createdAt = createdAt ?? DateTime.now();

  double get progress =>
      size <= 0 ? 0 : (uploadedBytes / size).clamp(0.0, 1.0);

  bool get isActive =>
      status == UploadStatus.pending || status == UploadStatus.uploading;

  /// 已上传字节数中已完成分片对应的部分（不含当前分片已写入的部分，
  /// 用于暂停时展示可靠进度）
  int get committedBytes => (nextPartNumber - 1) * partSize;
}

/// 夸克网盘上传管理器：单例队列 + 可并发的 worker 池。
/// 同一时刻最多 [UploadManager.parallelism] 个任务并行上传（由「我的」页
/// 设置的上传并行数决定），其余任务排队；单个文件内部按服务端分片大小
/// 顺序直传 OSS。
class UploadManager extends ChangeNotifier {
  static UploadManager? _instance;
  static UploadManager get I => _instance ??= UploadManager._();

  UploadManager._();

  final List<UploadTask> tasks = [];
  bool _running = false;
  Timer? _speedTimer;
  int _seq = 0;

  /// 当前允许同时上传的任务数。0 表示使用全局 [AppState.uploadParallelism]。
  int overrideParallelism = 0;

  /// 实际生效的上传并行数。
  int get parallelism {
    if (overrideParallelism > 0) return overrideParallelism;
    final g = AppState.I.uploadParallelism;
    return g > 0 ? g : 1;
  }

  // ---------------- 文件夹上传的目录 fid 缓存（一次批内有效） ----------------
  String _baseDirFid = '0';
  String? _rootFolderName;
  bool _folderBatch = false;
  final Map<String, String> _dirFidCache = {};

  static const _hashChunkSize = 4 * 1024 * 1024;
  static const _defaultPartSize = 10 * 1024 * 1024;

  // ---------------- 统计 ----------------

  int get activeCount => tasks.where((t) => t.isActive).length;
  int get doneCount =>
      tasks.where((t) => t.status == UploadStatus.done).length;
  int get failedCount =>
      tasks.where((t) => t.status == UploadStatus.failed).length;
  bool get hasActive => activeCount > 0;

  /// 进行中任务的总进度（0..1），无进行中任务时返回 0
  double get overallProgress {
    final active = tasks.where((t) => t.isActive).toList();
    if (active.isEmpty) return 0;
    final total = active.fold<int>(0, (s, t) => s + t.size);
    final done = active.fold<int>(0, (s, t) => s + t.uploadedBytes);
    return total <= 0 ? 0 : (done / total).clamp(0.0, 1.0);
  }

  // ---------------- 入队 ----------------

  /// 添加多个文件上传任务（目标为当前网盘目录）
  void addFiles(List<UploadSource> sources, String targetDirFid) {
    if (sources.isEmpty) return;
    _beginBatch(targetDirFid, null);
    for (final s in sources) {
      tasks.add(UploadTask(
        id: _nextId(),
        fileName: s.name,
        localPath: s.path,
        size: s.size,
      ));
    }
    notifyListeners();
    _kick();
  }

  /// 添加文件夹上传批次（文件 + 空目录，保持目录结构）
  void addFolderBatch({
    required List<UploadSource> files,
    required List<String> emptyDirs,
    required String targetDirFid,
    required String rootFolderName,
  }) {
    if (files.isEmpty && emptyDirs.isEmpty) return;
    _beginBatch(targetDirFid, rootFolderName);
    for (final s in files) {
      tasks.add(UploadTask(
        id: _nextId(),
        fileName: s.name,
        localPath: s.path,
        size: s.size,
        relDir: s.relDir,
      ));
    }
    for (final rel in emptyDirs) {
      tasks.add(UploadTask(
        id: _nextId(),
        fileName: _basename(rel),
        localPath: '',
        size: 0,
        relDir: rel,
        isDirOnly: true,
      ));
    }
    notifyListeners();
    _kick();
  }

  void _beginBatch(String targetDirFid, String? rootFolderName) {
    _baseDirFid = targetDirFid;
    _folderBatch = rootFolderName != null && rootFolderName.isNotEmpty;
    _rootFolderName = _folderBatch ? rootFolderName : null;
    _dirFidCache.clear();
  }

  String _nextId() =>
      'u${DateTime.now().microsecondsSinceEpoch}_${_seq++}';

  // ---------------- 控制 ----------------

  void cancel(UploadTask task) {
    task.cancelRequested = true;
    task.cancelToken?.cancel();
    // 还没被 worker 认领的任务直接置为已取消：否则 worker 取走后会先把整个文件
    // 读完算 MD5/SHA1 才检查取消标志，取消一个 8GB 文件要白读一遍。
    if (task.status == UploadStatus.pending) {
      task
        ..status = UploadStatus.canceled
        ..stage = UploadStage.queued
        ..speed = 0;
    }
    notifyListeners();
  }

  /// 暂停上传：中断当前网络请求，保留已上传分片与上传会话，
  /// 再次调用 [resume] 可从断点继续。
  void pause(UploadTask task) {
    if (!task.isActive) return;
    if (task.status == UploadStatus.pending) {
      // 排队中的任务没有活跃请求，直接转为暂停态。
      // 注意不能置成 uploading：没有 worker 会认领它，而 resume 只接受 paused，
      // 任务会永久卡在“上传中”。
      task
        ..paused = true
        ..status = UploadStatus.paused
        ..stage = UploadStage.queued
        ..speed = 0;
    } else {
      task
        ..paused = true
        ..cancelRequested = true
        ..cancelToken?.cancel();
    }
    notifyListeners();
  }

  /// 恢复上传：回到待上传状态，由 worker 从已保存的上传会话/etag 续传。
  void resume(UploadTask task) {
    if (task.status != UploadStatus.paused) return;
    task
      ..paused = false
      ..status = UploadStatus.pending
      ..stage = UploadStage.queued
      ..cancelRequested = false
      ..cancelToken = null;
    notifyListeners();
    _kick();
  }

  void retry(UploadTask task) {
    task
      ..status = UploadStatus.pending
      ..stage = UploadStage.queued
      ..error = null
      ..uploadedBytes = 0
      ..speed = 0
      ..cancelRequested = false
      ..cancelToken = null
      ..etags.clear()
      ..md5Hex = null
      ..sha1Hex = null
      ..session = null
      ..partSize = 0
      ..nextPartNumber = 1
      ..hashingDone = false;
    notifyListeners();
    _kick();
  }

  void remove(UploadTask task) {
    task.cancelRequested = true;
    task.cancelToken?.cancel();
    tasks.remove(task);
    notifyListeners();
  }

  void clearDone() {
    tasks.removeWhere((t) =>
        t.status == UploadStatus.done || t.status == UploadStatus.canceled);
    notifyListeners();
  }

  // ---------------- 批量控制 ----------------

  void pauseAll(List<UploadTask> list) {
    final targets = list.where((t) => t.isActive).toList();
    if (targets.isEmpty) return;
    // 复用 pause()，排队中的任务同样要直接转 paused，否则批量暂停后会卡死
    for (final t in targets) {
      pause(t);
    }
  }

  void resumeAll(List<UploadTask> list) {
    final targets = list.where((t) => t.status == UploadStatus.paused).toList();
    if (targets.isEmpty) return;
    for (final t in targets) {
      t
        ..paused = false
        ..status = UploadStatus.pending
        ..stage = UploadStage.queued
        ..cancelRequested = false
        ..cancelToken = null;
    }
    notifyListeners();
    _kick();
  }

  void removeAll(List<UploadTask> list) {
    final ids = list.map((t) => t.id).toSet();
    for (final t in list) {
      t.cancelRequested = true;
      t.cancelToken?.cancel();
    }
    tasks.removeWhere((t) => ids.contains(t.id));
    notifyListeners();
  }

  // ---------------- worker ----------------

  /// 串行 worker 列表（每槽一个）。任务并发数 = [parallelism]。
  final List<Future<void>> _workers = [];

  /// 并发对数：同一时刻最多 [parallelism] 个任务同时上传，
  /// 其余任务保持 pending 排队；每个 worker 依次取下一个 pending 任务。
  Future<void> _kick() async {
    if (_running) return;
    _running = true;
    _ensureSpeedTimer();
    try {
      final slots = parallelism.clamp(1, 8);
      for (var i = 0; i < slots && _running; i++) {
        _workers.add(_workerLoop());
      }
      await Future.wait(_workers);
    } finally {
      _workers.clear();
      _running = false;
      if (!hasActive) {
        _speedTimer?.cancel();
        _speedTimer = null;
      }
    }
  }

  Future<void> _workerLoop() async {
    while (_running) {
      final task =
          tasks.where((t) => t.status == UploadStatus.pending).firstOrNull;
      if (task == null) break;
      await _uploadOne(task);
    }
  }

  Future<void> _uploadOne(UploadTask task) async {
    task
      ..status = UploadStatus.uploading
      ..stage = UploadStage.hashing
      ..paused = false
      ..error = null
      ..cancelToken = CancelToken();
    notifyListeners();
    final app = AppState.I;
    RandomAccessFile? raf;
    try {
      // 进入 worker 前可能已被取消（排队阶段点的取消），直接收尾，不做任何 IO
      if (task.cancelRequested && !task.paused) {
        task
          ..status = UploadStatus.canceled
          ..stage = UploadStage.queued;
        return;
      }

      // 空文件夹任务：仅创建远端目录
      if (task.isDirOnly) {
        task.stage = UploadStage.merging;
        await _resolveDirFid(task.relDir);
        _finishDone(task);
        return;
      }

      final file = File(task.localPath);
      final stat = await file.stat();
      task.size = stat.size;
      final mime = mimeFor(task.fileName);

      // 1. 计算 md5/sha1（供秒传校验；分块推进进度）
      //    暂停后恢复时保留哈希结果，直接跳过
      if (!task.hashingDone) {
        task.uploadedBytes = 0;
        task.lastSampleBytes = 0;
        task.lastSampleTs = DateTime.now();
        final (md5Hex, sha1Hex) = await _hashFile(file, task);
        task
          ..md5Hex = md5Hex
          ..sha1Hex = sha1Hex
          ..hashingDone = true;
      }
      if (_settleIfInterrupted(task)) return;

      // 2. 上传预申请（暂停后恢复时复用原会话，不重复申请）
      final targetFid = await _resolveDirFid(task.relDir);
      final session = task.session ??
          await app.quark.uploadPre(
            pdirFid: targetFid,
            fileName: task.fileName,
            size: task.size,
            mime: mime,
            createdAt: stat.modified.millisecondsSinceEpoch,
            updatedAt: stat.modified.millisecondsSinceEpoch,
          );
      if (_settleIfInterrupted(task)) return;
      task.session = session;
      task.partSize = session.partSize > 0 ? session.partSize : _defaultPartSize;
      if (session.finish) {
        _finishDone(task);
        return;
      }
      if (task.hashingDone && task.md5Hex != null && task.sha1Hex != null) {
        // 3. 秒传校验（哈希命中直接完成）
        final instant = await app.quark.uploadHash(
            md5: task.md5Hex!, sha1: task.sha1Hex!, taskId: session.taskId);
        if (_settleIfInterrupted(task)) return;
        if (instant) {
          _finishDone(task);
          return;
        }
      }

      // 4. 分片上传（暂停后恢复时跳过已传分片）
      task.stage = UploadStage.uploading;
      task.uploadedBytes = task.committedBytes;
      raf = await file.open();
      var offset = task.committedBytes;
      var partNumber = task.nextPartNumber;
      while (offset < task.size) {
        if (_settleIfInterrupted(task)) return;
        final len = task.partSize < task.size - offset
            ? task.partSize
            : task.size - offset;
        final bytes = await _readExact(raf, len);
        final etag = await _uploadPartWithRetry(
            task, session, partNumber, bytes, mime);
        task.etags.add(etag);
        offset += len;
        task.nextPartNumber = partNumber + 1;
        partNumber++;
        task.uploadedBytes = offset;
        notifyListeners();
      }

      // 5. 合并分片 + 完成登记
      task.stage = UploadStage.merging;
      await app.quark.uploadCommit(
          session: session, etags: task.etags, mime: mime);
      await app.quark.uploadFinish(
          objKey: session.objKey, taskId: session.taskId);
      await Future<void>.delayed(const Duration(seconds: 1));
      _finishDone(task);
    } catch (e) {
      if (task.paused) {
        // 用户点了「暂停」：cancelToken 中断抛出的异常按暂停处理
        task.status = UploadStatus.paused;
      } else if (task.cancelRequested) {
        task.status = UploadStatus.canceled;
      } else {
        task.status = UploadStatus.failed;
        task.error = e.toString();
        AppLogger.I.e('upload', '上传失败 ${task.fileName}: $e');
        unawaited(UploadNotifier.showFailed(task.fileName, e.toString()));
      }
      notifyListeners();
    } finally {
      await raf?.close();
      task.cancelToken = null;
    }
  }

  void _finishDone(UploadTask task) {
    task
      ..status = UploadStatus.done
      ..stage = UploadStage.queued
      ..uploadedBytes = task.size
      ..speed = 0;
    notifyListeners();
    unawaited(UploadNotifier.showDone(task.fileName));
  }

  /// 中断收尾：区分用户「暂停」与「取消」，返回任务是否已中断。
  /// 之前两种情况统一置为 paused，导致取消排队任务最终显示成「已暂停」。
  bool _settleIfInterrupted(UploadTask task) {
    if (task.status == UploadStatus.paused) return true;
    if (!task.cancelRequested) return false;
    task
      ..status = task.paused ? UploadStatus.paused : UploadStatus.canceled
      ..speed = 0;
    notifyListeners();
    return true;
  }

  // ---------------- 分片 ----------------

  Future<String> _uploadPartWithRetry(
    UploadTask task,
    QuarkUploadSession session,
    int partNumber,
    Uint8List bytes,
    String mime,
  ) async {
    const maxAttempts = 3;
    Object? lastErr;
    for (var attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        return await AppState.I.quark.uploadPart(
          session: session,
          partNumber: partNumber,
          bytes: bytes,
          mime: mime,
          cancelToken: task.cancelToken,
        );
      } catch (e) {
        lastErr = e;
        if (task.cancelRequested) rethrow;
        AppLogger.I.w('upload',
            '分片 $partNumber 第 $attempt 次失败: $e，稍后重试');
        await Future<void>.delayed(Duration(seconds: attempt));
      }
    }
    throw QuarkException(-1, '分片 $partNumber 上传失败: $lastErr');
  }

  Future<Uint8List> _readExact(RandomAccessFile raf, int len) async {
    final builder = BytesBuilder(copy: false);
    var remaining = len;
    while (remaining > 0) {
      final chunk = await raf.read(remaining);
      if (chunk.isEmpty) break;
      builder.add(chunk);
      remaining -= chunk.length;
    }
    // 读不满说明源文件被截断/改写：静默传入短分片会在合并阶段报出
    // 难以定位的错误，这里直接失败并提示。
    if (builder.length != len) {
      throw QuarkException(
          -1, '读取源文件失败：期望 $len 字节，实际 ${builder.length} 字节（文件可能已被修改）');
    }
    return builder.takeBytes();
  }

  // ---------------- 哈希（分块推进进度） ----------------

  Future<(String, String)> _hashFile(File file, UploadTask task) async {
    final md5Capture = _DigestCapture();
    final sha1Capture = _DigestCapture();
    final md5Sink = md5.startChunkedConversion(md5Capture);
    final sha1Sink = sha1.startChunkedConversion(sha1Capture);
    final raf = await file.open();
    var processed = 0;
    try {
      while (true) {
        // 哈希阶段也要能被暂停/取消打断，否则大文件暂停后仍会继续读盘
        if (task.cancelRequested) {
          throw QuarkException(-1, '上传已中断');
        }
        final chunk = await raf.read(_hashChunkSize);
        if (chunk.isEmpty) break;
        md5Sink.add(chunk);
        sha1Sink.add(chunk);
        processed += chunk.length;
        task.uploadedBytes = processed;
        // 每 16MB 或结束时刷新一次界面
        if (processed % (_hashChunkSize * 4) < _hashChunkSize ||
            processed >= task.size) {
          notifyListeners();
        }
      }
    } finally {
      await raf.close();
      md5Sink.close();
      sha1Sink.close();
    }
    return (md5Capture.digest!.toString(), sha1Capture.digest!.toString());
  }

  // ---------------- 远端目录 ----------------

  /// 解析相对目录对应的远端 fid（按需逐级创建）
  Future<String> _resolveDirFid(String relDir) async {
    if (!_folderBatch) return _baseDirFid;
    final cached = _dirFidCache[relDir];
    if (cached != null) return cached;
    final String fid;
    if (relDir.isEmpty) {
      fid = await AppState.I.quark.createFolder(_baseDirFid, _rootFolderName!);
    } else {
      final idx = relDir.lastIndexOf('/');
      final parentRel = idx < 0 ? '' : relDir.substring(0, idx);
      final parentFid = await _resolveDirFid(parentRel);
      final name = idx < 0 ? relDir : relDir.substring(idx + 1);
      fid = await AppState.I.quark.createFolder(parentFid, name);
    }
    _dirFidCache[relDir] = fid;
    return fid;
  }

  static String _basename(String path) {
    final norm = path.replaceAll('\\', '/');
    final idx = norm.lastIndexOf('/');
    return idx < 0 ? norm : norm.substring(idx + 1);
  }

  // ---------------- 速度采样 ----------------

  void _ensureSpeedTimer() {
    if (_speedTimer != null) return;
    _speedTimer = Timer.periodic(const Duration(milliseconds: 500), (_) {
      final now = DateTime.now();
      var changed = false;
      for (final t in tasks) {
        if (t.status != UploadStatus.uploading) continue;
        final dt = now.difference(t.lastSampleTs).inMilliseconds;
        if (dt <= 0) continue;
        final delta = t.uploadedBytes - t.lastSampleBytes;
        t.speed = delta > 0 ? delta / dt * 1000 : 0;
        t.lastSampleBytes = t.uploadedBytes;
        t.lastSampleTs = now;
        changed = true;
      }
      if (changed) {
        notifyListeners();
      } else if (!hasActive) {
        _speedTimer?.cancel();
        _speedTimer = null;
      }
    });
  }
}

/// 捕获 Hash 分块转换的最终摘要（HashingSink 在 close 时下发最终 Digest）
class _DigestCapture implements Sink<Digest> {
  Digest? digest;

  @override
  void add(Digest data) {
    digest = data;
  }

  @override
  void close() {}
}
