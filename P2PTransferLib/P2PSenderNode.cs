using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace P2PTransferLib
{
    /// <summary>
    /// P2P 송신자(서버) 모듈
    /// - 프로그램 내에 글로벌 변수 하나(또는 P2PSenderNode.Instance 싱글톤)만 두고 사용합니다.
    /// - chID(채널ID) + msgID(파일ID) 조합으로 파일을 등록하고, 수신자가 (peerID, peerName, chID, msgID)로 요청하면 백그라운드로 동시 전송합니다.
    /// - 잘못된 파일 경로, 포트 번호, 미등록 파일 요청, 네트워크 끊김 등 모든 예외 상황을 내부에서 안전하게 처리하고 OnError / OnLog로 상세 메시지를 전달합니다.
    /// </summary>
    public class P2PSenderNode : IDisposable
    {
        /// <summary>
        /// 어디서든 하나로 접근 가능한 글로벌 싱글톤 인스턴스
        /// </summary>
        public static P2PSenderNode Instance { get; } = new P2PSenderNode();

        public int Port { get; private set; }
        public bool IsRunning => _isRunning;

        /// <summary>
        /// 고정 패킷(조각) 크기: 기본 64KB
        /// </summary>
        public int ChunkSize { get; set; } = 64 * 1024;

        /// <summary>
        /// 등록된 파일의 유효 시간 (기본 30분)
        /// </summary>
        public TimeSpan ValidDuration { get; set; } = TimeSpan.FromMinutes(30);

        private int _maxConcurrentReceivers = 3;
        /// <summary>
        /// 최대 동시 전송 수 (기본 3). 초과하는 요청은 자동으로 대기(WaitQueue) 후 순차 전송됨.
        /// </summary>
        public int MaxConcurrentReceivers
        {
            get => _maxConcurrentReceivers;
            set
            {
                _maxConcurrentReceivers = Math.Max(1, value);
                ProcessWaitingQueue();
            }
        }

        private int _speedLimitKbps = 0;
        /// <summary>
        /// 전송 속도 제한 (KB/s). 0이면 무제한.
        /// </summary>
        public int SpeedLimitKbps
        {
            get => _speedLimitKbps;
            set => _speedLimitKbps = Math.Max(0, value);
        }

        /// <summary>
        /// 전송 중(Transferring)일 때 OnProgress 이벤트 및 로그를 발생시키는 최소 시간 간격 (밀리초 단위, 기본값: 500ms = 0.5초)
        /// </summary>
        public double ProgressIntervalMs { get; set; } = 500.0;

        /// <summary>
        /// 송신자 전체가 일시정지(PauseTransfer()) 상태인지 여부 (true이면 새로 등록/요청되는 파일도 송신 일시정지 상태로 보류됨)
        /// </summary>
        public bool IsAllPausedBySender { get; private set; }

        /// <summary>
        /// 수신자 이벤트(일시정지/취소/완료/중지)를 송신자 대표 상태로 임시 표시하는 유지 시간 (기본값: 5초)
        /// 이 시간이 지나면 자동으로 기본 상태(전송중 또는 전송대기)로 복귀합니다.
        /// </summary>
        public TimeSpan ReceiverEventDisplayDuration { get; set; } = TimeSpan.FromSeconds(5);

        private TcpListener _listener;
        private CancellationTokenSource _cts;
        private bool _isRunning;

        // 등록된 송신 파일 목록 (Key: "{chId}_{msgId}")
        private readonly ConcurrentDictionary<string, RegisteredFileItem> _registeredFiles = new ConcurrentDictionary<string, RegisteredFileItem>();

        // 수신자별 송신 상태 기록 목록 (Key: "{chId}_{msgId}_{peerId}")
        private readonly ConcurrentDictionary<string, SenderTransferStatusItem> _transferStatusMap = new ConcurrentDictionary<string, SenderTransferStatusItem>();

        // 현재 연결되어 전송 중인 활성 소켓 세션 목록 (Key: SessionKey)
        private readonly ConcurrentDictionary<string, ClientSession> _activeSessions = new ConcurrentDictionary<string, ClientSession>();

        // 동시 전송 제한 슬롯 및 대기열 관리
        private readonly object _queueLock = new object();
        private int _activeTransferCount = 0;
        private readonly Queue<TaskCompletionSource<bool>> _waitingQueue = new Queue<TaskCompletionSource<bool>>();

        /// <summary>
        /// 단순 로그 출력 이벤트
        /// </summary>
        public event Action<string> OnLog;

        /// <summary>
        /// 진행 상태 이벤트 (WaitingQueue, Transferring, Paused, Completed, Cancelled, Expired, Error, FileMissing 모두 전달됨)
        /// </summary>
        public event EventHandler<TransferProgressEventArgs> OnProgress;

        /// <summary>
        /// 상세 오류 이벤트 (잘못된 파일 등록, 포트 충돌, 미등록 파일 요청, 네트워크 오류 등 발생 시 호출됨)
        /// </summary>
        public event EventHandler<P2PErrorEventArgs> OnError;

        private class ClientSession
        {
            public string SessionKey { get; set; }
            public string PeerId { get; set; }
            public string PeerName { get; set; }
            public string ChId { get; set; }
            public string MsgId { get; set; }
            public RegisteredFileItem FileItem { get; set; }
            public int LastChunkIndex { get; set; }
            public long LastProgressTick { get; set; }
            public TcpClient Client { get; set; }
            public NetworkStream Stream { get; set; }
            public P2PCryptoSession Crypto { get; set; }
            public SemaphoreSlim WriteLock { get; } = new SemaphoreSlim(1, 1);
            public CancellationTokenSource Cts { get; set; }
            public bool IsSlotAcquired { get; set; }
            public bool IsPausedBySender { get; set; }
            public bool IsPausedByReceiver { get; set; }
            public bool IsEffectivelyPaused => IsPausedBySender || IsPausedByReceiver;
            public bool IsCancelled { get; set; }
            public bool IsCompleted { get; set; }
            public bool IsDisconnected { get; set; }
            public bool IsTerminatedByControl { get; set; }
        }

        private Task SendSessionFrameAsync(
            ClientSession session, P2PCommand cmd, int chunkIndex, byte[] payload, CancellationToken ct,
            P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
        {
            int len = payload != null ? payload.Length : 0;
            return SendSessionFrameAsync(session, cmd, chunkIndex, payload, 0, len, ct, flags, subCode);
        }

        private async Task SendSessionFrameAsync(
            ClientSession session, P2PCommand cmd, int chunkIndex, byte[] payload, int payloadOffset, int payloadLen, CancellationToken ct,
            P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
        {
            await session.WriteLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await FrameStreamHelper.WriteFrameAsync(session.Stream, session.Crypto, cmd, chunkIndex, payload, payloadOffset, payloadLen, ct, flags, subCode).ConfigureAwait(false);
            }
            finally
            {
                session.WriteLock.Release();
            }
        }

        private Task SendSessionControlAsync(
            ClientSession session, P2PCommand cmd, int chunkIndex, string textPayload, CancellationToken ct,
            P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
        {
            byte[] payload = string.IsNullOrEmpty(textPayload) ? null : System.Text.Encoding.UTF8.GetBytes(textPayload);
            return SendSessionFrameAsync(session, cmd, chunkIndex, payload, ct, flags, subCode);
        }

        public static string BuildFileKey(string chId, string msgId)
        {
            return $"{(chId ?? "").Trim()}_{(msgId ?? "").Trim()}";
        }

        /// <summary>
        /// 1. 송신자(서버) P2P TCP 포트를 백그라운드로 오픈합니다.
        /// 잘못된 포트 번호나 IP, 이미 사용 중인 포트일 경우 예외로 죽지 않고 오류 로그/이벤트를 발생시킵니다.
        /// </summary>
        public bool StartServer(int port, string bindIp = "127.0.0.1")
        {
            if (_isRunning)
            {
                Log($"[서버 안내] 이미 포트 {Port}에서 P2P 송신 서버가 실행 중입니다.");
                return true;
            }

            if (port <= 0 || port > 65535)
            {
                RaiseError(P2PErrorCode.InvalidParameter, null, null, null, null,
                    $"잘못된 포트 번호({port})입니다. 포트 번호는 1 ~ 65535 사이여야 합니다.");
                return false;
            }

            IPAddress ip = IPAddress.Any;
            if (!string.IsNullOrWhiteSpace(bindIp))
            {
                string trimmedIp = bindIp.Trim();
                if (trimmedIp == "127.0.0.1" || trimmedIp.Equals("localhost", StringComparison.OrdinalIgnoreCase))
                {
                    ip = IPAddress.Loopback; // 로컬 테스트 시 방화벽 팝업 방지
                }
                else if (trimmedIp == "0.0.0.0" || trimmedIp == "*")
                {
                    ip = IPAddress.Any;
                }
                else if (!IPAddress.TryParse(trimmedIp, out ip))
                {
                    RaiseError(P2PErrorCode.InvalidParameter, null, null, null, null,
                        $"잘못된 바인딩 IP 주소 형식('{bindIp}')입니다. 올바른 IPv4 주소를 입력해주세요.");
                    return false;
                }
            }

            try
            {
                Port = port;
                _cts = new CancellationTokenSource();
                _listener = new TcpListener(ip, port);
                _listener.Start();
                _isRunning = true;

                Log($"[서버 시작] P2P 송신 서버 포트 오픈 완료 (Bind={ip}:{port}, 패킷크기={ChunkSize / 1024}KB, 동시제한={MaxConcurrentReceivers})");
                Task.Run(() => AcceptClientsLoopAsync(_cts.Token));
                return true;
            }
            catch (SocketException sockEx)
            {
                _isRunning = false;
                RaiseError(P2PErrorCode.ServerBindError, null, null, null, null,
                    $"서버 포트({ip}:{port}) 오픈 실패: 이미 다른 프로그램이 포트를 사용 중이거나 해당 IP에 바인딩할 수 없습니다. ({sockEx.Message})", sockEx);
                return false;
            }
            catch (Exception ex)
            {
                _isRunning = false;
                RaiseError(P2PErrorCode.ServerBindError, null, null, null, null,
                    $"서버 시작 중 알 수 없는 오류 발생: {ex.Message}", ex);
                return false;
            }
        }

        /// <summary>
        /// 송신자(서버) 포트를 닫고 진행 중인 모든 연결을 중단합니다.
        /// </summary>
        public void StopServer()
        {
            if (!_isRunning) return;
            _isRunning = false;

            try { _cts?.Cancel(); } catch { }
            try { _listener?.Stop(); } catch { }

            foreach (var kv in _activeSessions)
            {
                var s = kv.Value;
                s.IsTerminatedByControl = true;
                try
                {
                    if (s.Crypto != null && s.Stream != null)
                    {
                        SendSessionControlAsync(s, P2PCommand.Error, s.LastChunkIndex, "SERVER_STOPPED:송신자 서버가 중지되어 연결이 끊어졌습니다.", CancellationToken.None).Wait(100);
                    }
                }
                catch { }
                try { s.Cts?.Cancel(); } catch { }
                try { s.Client?.Close(); } catch { }

                if (s.FileItem != null && !s.IsCancelled)
                {
                    RaiseProgress(s.SessionKey, s.FileItem, s.PeerId, s.PeerName, s.LastChunkIndex, TransferStatus.Disconnected, "송신자 서버 중지로 연결 종료됨", true, P2PErrorCode.NetworkDisconnected);
                }
            }
            _activeSessions.Clear();

            IsAllPausedBySender = false;
            foreach (var f in _registeredFiles.Values)
            {
                f.IsPausedBySender = false;
            }

            lock (_queueLock)
            {
                _activeTransferCount = 0;
                while (_waitingQueue.Count > 0)
                {
                    _waitingQueue.Dequeue().TrySetCanceled();
                }
            }

            Log("[서버 중지] P2P 송신 서버가 중지되었습니다.");
        }

        /// <summary>
        /// 2. 전송할 파일과 채널ID(chId), 파일ID(msgId)를 서버에 등록합니다. (유효시간 기본 30분)
        /// 존재하지 않는 파일이나 잘못된 값을 입력해도 프로그램이 죽지 않고 오류 메시지를 출력한 뒤 null을 반환합니다.
        /// </summary>
        public RegisteredFileItem RegisterFile(string chId, string msgId, string filePath)
        {
            TryRegisterFile(chId, msgId, filePath, out RegisteredFileItem item, out _);
            return item;
        }

        /// <summary>
        /// 안전한 파일 등록 메서드 (성공 여부 bool 반환 및 실패 시 상세 errorMessage 반환)
        /// </summary>
        public bool TryRegisterFile(string chId, string msgId, string filePath, out RegisteredFileItem registeredItem, out string errorMessage)
        {
            registeredItem = null;
            errorMessage = null;

            if (string.IsNullOrWhiteSpace(chId))
            {
                chId = "DEFAULT_CH";
            }

            if (string.IsNullOrWhiteSpace(msgId))
            {
                errorMessage = "파일ID(msgID)가 비어 있습니다. 유효한 파일ID(msgID)를 입력해주세요.";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
                return false;
            }

            if (string.IsNullOrWhiteSpace(filePath))
            {
                errorMessage = $"파일 경로가 입력되지 않았습니다. (chID:'{chId}', msgID:'{msgId}')";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
                return false;
            }

            try
            {
                string cleanPath = filePath.Trim().Trim('"');
                if (cleanPath.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
                {
                    errorMessage = $"파일 경로에 허용되지 않는 잘못된 문자가 포함되어 있습니다: '{filePath}'";
                    RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
                    return false;
                }

                if (!File.Exists(cleanPath))
                {
                    errorMessage = $"등록할 파일이 존재하지 않습니다. 경로를 확인해주세요: '{cleanPath}' (chID:'{chId}', msgID:'{msgId}')";
                    RaiseError(P2PErrorCode.SourceFileNotFound, chId, msgId, null, null, errorMessage);
                    return false;
                }

                var fi = new FileInfo(cleanPath);
                string key = BuildFileKey(chId, msgId);

                // (chId, msgId, filePath)가 모두 동일한 중복 아이템이 이미 등록되어 있는지 확인
                if (_registeredFiles.TryGetValue(key, out var existingItem))
                {
                    if (string.Equals(existingItem.LocalSourcePath, fi.FullName, StringComparison.OrdinalIgnoreCase) && !existingItem.IsExpired)
                    {
                        registeredItem = existingItem;
                        errorMessage = $"이미 동일한 파일(chID:'{chId.Trim()}', msgID:'{msgId.Trim()}', 경로:'{fi.FullName}')이 등록되어 있어 중복 등록을 건너뜁니다.";
                        Log("[중복 등록 무시] " + errorMessage);
                        return false;
                    }
                }

                // 파일 읽기 접근 권한 사전 테스트
                using (var testFs = new FileStream(fi.FullName, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
                {
                }

                int currentChunkSize = ChunkSize > 0 ? ChunkSize : 64 * 1024;
                int totalChunks = (int)((fi.Length + currentChunkSize - 1) / currentChunkSize);
                if (totalChunks == 0) totalChunks = 1;

                var nowUtc = DateTime.UtcNow;
                registeredItem = new RegisteredFileItem
                {
                    ChId = chId.Trim(),
                    MsgId = msgId.Trim(),
                    FileName = fi.Name,
                    LocalSourcePath = fi.FullName,
                    FileSize = fi.Length,
                    ChunkSize = currentChunkSize,
                    TotalChunks = totalChunks,
                    CreatedUtcTicks = nowUtc.Ticks,
                    ExpireUtcTicks = nowUtc.Add(ValidDuration).Ticks,
                    IsPausedBySender = IsAllPausedBySender
                };

                _registeredFiles[key] = registeredItem;
                Log($"[파일 등록 완료] chID='{registeredItem.ChId}', msgID='{registeredItem.MsgId}', 파일명='{registeredItem.FileName}', 크기={FormatBytes(registeredItem.FileSize)} (총 {registeredItem.TotalChunks}패킷, 유효시간:{registeredItem.RemainingValidTimeText})");
                return true;
            }
            catch (UnauthorizedAccessException authEx)
            {
                errorMessage = $"파일 읽기 권한이 없거나 접근이 거부되었습니다: '{filePath}' ({authEx.Message})";
                RaiseError(P2PErrorCode.DiskAccessError, chId, msgId, null, null, errorMessage, authEx);
                return false;
            }
            catch (IOException ioEx)
            {
                errorMessage = $"파일이 다른 프로그램에서 독점 사용 중이어서 읽을 수 없습니다: '{filePath}' ({ioEx.Message})";
                RaiseError(P2PErrorCode.DiskAccessError, chId, msgId, null, null, errorMessage, ioEx);
                return false;
            }
            catch (Exception ex)
            {
                errorMessage = $"파일 등록 중 오류 발생 ('{filePath}'): {ex.Message}";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage, ex);
                return false;
            }
        }

        /// <summary>
        /// 등록했던 송신 파일(chId, msgId)을 서버 목록에서 등록 해제(Unregister)합니다.
        /// 만약 해당 파일을 현재 전송 중인 세션이 있다면 함께 취소합니다.
        /// </summary>
        public bool UnregisterFile(string chId, string msgId)
        {
            if (string.IsNullOrWhiteSpace(chId)) chId = "DEFAULT_CH";
            if (string.IsNullOrWhiteSpace(msgId))
            {
                Log("[등록 해제 실패] 파일ID(msgID)가 비어 있습니다.");
                return false;
            }

            string key = BuildFileKey(chId, msgId);
            if (_registeredFiles.TryRemove(key, out var removed))
            {
                // 진행 중인 전송이 있으면 함께 취소
                CancelTransfer(removed.ChId, removed.MsgId);

                // 상태 기록 맵에서도 정리
                foreach (var kv in _transferStatusMap.ToList())
                {
                    if (kv.Value.ChId == removed.ChId && kv.Value.MsgId == removed.MsgId)
                    {
                        _transferStatusMap.TryRemove(kv.Key, out _);
                    }
                }

                Log($"[파일 등록 해제(Unregister)] chID='{removed.ChId}', msgID='{removed.MsgId}', 파일명='{removed.FileName}' 등록 해제 완료.");
                return true;
            }
            else
            {
                Log($"[등록 해제 안내] 등록되어 있지 않은 파일입니다. (chID:'{chId.Trim()}', msgID:'{msgId.Trim()}')");
                return false;
            }
        }

        /// <summary>
        /// 등록된 모든 송신 파일을 일괄 등록 해제(UnregisterAll)합니다.
        /// </summary>
        public void UnregisterAllFiles()
        {
            foreach (var item in _registeredFiles.Values.ToList())
            {
                UnregisterFile(item.ChId, item.MsgId);
            }
            _registeredFiles.Clear();
            _transferStatusMap.Clear();
            Log("[전체 파일 등록 해제] 모든 송신 파일 등록이 초기화되었습니다.");
        }

        /// <summary>
        /// [송신 파일 목록 조회 1]
        /// 등록된 송신 파일들의 목록과 각 파일의 상태(Ready, Expired, FileMissing) 및 남은 유효시간(RemainingValidTimeText)을 조회합니다.
        /// </summary>
        public List<RegisteredFileItem> GetRegisteredFiles(string chId = null)
        {
            var query = _registeredFiles.Values.AsEnumerable();
            if (!string.IsNullOrWhiteSpace(chId))
            {
                query = query.Where(x => x.ChId == chId.Trim());
            }
            return query.OrderBy(x => x.CreatedUtcTicks).ToList();
        }

        /// <summary>
        /// [송신 전송 상태 목록 조회 2]
        /// 각 수신자(사번/이름)별로 현재 전송 중이거나 완료/취소/대기 중인 송신 상태와 진행률(%), 남은 유효시간을 조회합니다.
        /// </summary>
        public List<SenderTransferStatusItem> GetSenderTransferList(string chId = null, string msgId = null)
        {
            var query = _transferStatusMap.Values.AsEnumerable();
            if (!string.IsNullOrWhiteSpace(chId))
                query = query.Where(x => x.ChId == chId.Trim());
            if (!string.IsNullOrWhiteSpace(msgId))
                query = query.Where(x => x.MsgId == msgId.Trim());

            return query.ToList();
        }

        /// <summary>
        /// [송신자 대표 상태 체크 함수]
        /// chId, msgId를 입력하면 현재 해당 파일의 송신자 대표 상태(대기, 전송중, 송신자일시정지, 송신취소, 유효시간만료)를 반환합니다.
        /// - 한 명이라도 전송 중이면 기본 상태는 '전송중(Transferring)'입니다.
        /// - 다수 수신자 중 최근에 일시정지/취소/중지/완료 이벤트가 발생하면 5초(ReceiverEventDisplayDuration) 동안
        ///   해당 수신자 상태(PausedByReceiver, CancelledByReceiver, CompletedByReceiver, DisconnectedByReceiver)를 표기한 뒤
        ///   자동으로 기본 상태(전송중 또는 전송대기)로 복귀합니다.
        /// </summary>
        public SenderFileStatusInfo GetSenderFileStatus(string chId, string msgId)
        {
            string cleanChId = string.IsNullOrWhiteSpace(chId) ? "DEFAULT_CH" : chId.Trim();
            string cleanMsgId = (msgId ?? "").Trim();
            string key = BuildFileKey(cleanChId, cleanMsgId);

            if (!_registeredFiles.TryGetValue(key, out var fileItem))
            {
                return new SenderFileStatusInfo
                {
                    ChId = cleanChId,
                    MsgId = cleanMsgId,
                    Status = SenderFileStatus.Unregistered,
                    BaseStatus = SenderFileStatus.Unregistered,
                    StatusText = "미등록",
                    RemainingValidTimeText = "-"
                };
            }

            return BuildSenderFileStatusInfo(fileItem);
        }

        /// <summary>
        /// 등록된 모든 송신 파일(또는 특정 chId)의 송신자 대표 상태 목록을 한 번에 조회합니다.
        /// </summary>
        public List<SenderFileStatusInfo> GetAllSenderFileStatuses(string chId = null)
        {
            return GetRegisteredFiles(chId).Select(BuildSenderFileStatusInfo).ToList();
        }

        private SenderFileStatusInfo BuildSenderFileStatusInfo(RegisteredFileItem fileItem)
        {
            int activeTransferringCount = 0;
            int waitingQueueCount = 0;
            int pausedReceiverCount = 0;

            foreach (var kv in _activeSessions)
            {
                var s = kv.Value;
                if (s.FileItem != fileItem) continue;
                if (s.IsCancelled || s.IsCompleted || s.IsDisconnected || s.IsTerminatedByControl) continue;

                if (s.IsEffectivelyPaused)
                {
                    pausedReceiverCount++;
                }
                else if (s.IsSlotAcquired)
                {
                    activeTransferringCount++;
                }
                else
                {
                    waitingQueueCount++;
                }
            }

            int completedCount = _transferStatusMap.Values.Count(x =>
                x.ChId == fileItem.ChId && x.MsgId == fileItem.MsgId && x.Status == TransferStatus.Completed);

            // 1) 기본 상태 계산 (송신취소 > 전송중(1명 이상) > 유효시간만료 > 파일없음 > 송신자일시정지 > 전송대기)
            SenderFileStatus baseStatus;
            if (fileItem.IsCancelledBySender)
            {
                baseStatus = SenderFileStatus.CancelledBySender;
            }
            else if (activeTransferringCount > 0)
            {
                baseStatus = SenderFileStatus.Transferring;
            }
            else if (fileItem.IsExpired)
            {
                baseStatus = SenderFileStatus.Expired;
            }
            else if (!fileItem.IsSourceFileExists)
            {
                baseStatus = SenderFileStatus.FileMissing;
            }
            else if (fileItem.IsPausedBySender)
            {
                baseStatus = SenderFileStatus.PausedBySender;
            }
            else
            {
                baseStatus = SenderFileStatus.Ready;
            }

            // 2) 최근 수신자 이벤트 5초 임시 표기 확인 (단, 송신자 본인이 취소/일시정지한 상태에서는 송신자 상태 우선)
            SenderFileStatus effectiveStatus = baseStatus;
            bool isTransient = false;
            double remainingTransientSec = 0.0;
            string lastPeerId = null;
            string lastPeerName = null;

            bool allowTransient = (baseStatus != SenderFileStatus.CancelledBySender && baseStatus != SenderFileStatus.PausedBySender);
            lock (fileItem.StatusLock)
            {
                if (allowTransient && fileItem.TransientStatus.HasValue)
                {
                    double remSec = (fileItem.TransientExpireUtc - DateTime.UtcNow).TotalSeconds;
                    if (remSec > 0)
                    {
                        effectiveStatus = fileItem.TransientStatus.Value;
                        isTransient = true;
                        remainingTransientSec = Math.Round(remSec, 1);
                        lastPeerId = fileItem.TransientPeerId;
                        lastPeerName = fileItem.TransientPeerName;
                    }
                    else
                    {
                        fileItem.TransientStatus = null;
                    }
                }
            }

            return new SenderFileStatusInfo
            {
                ChId = fileItem.ChId,
                MsgId = fileItem.MsgId,
                FileName = fileItem.FileName,
                Status = effectiveStatus,
                BaseStatus = baseStatus,
                StatusText = FormatSenderFileStatusText(effectiveStatus, activeTransferringCount, waitingQueueCount, lastPeerName),
                IsTransientReceiverEvent = isTransient,
                TransientRemainingSeconds = remainingTransientSec,
                LastEventPeerId = lastPeerId,
                LastEventPeerName = lastPeerName,
                ActiveTransferringCount = activeTransferringCount,
                WaitingQueueCount = waitingQueueCount,
                PausedReceiverCount = pausedReceiverCount,
                CompletedReceiverCount = completedCount,
                IsExpired = fileItem.IsExpired,
                RemainingValidTime = fileItem.RemainingValidTime,
                RemainingValidTimeText = fileItem.RemainingValidTimeText
            };
        }

        private static string FormatSenderFileStatusText(SenderFileStatus status, int activeCount, int waitingCount, string peerName)
        {
            string who = !string.IsNullOrWhiteSpace(peerName) ? $" ({peerName})" : "";
            switch (status)
            {
                case SenderFileStatus.Ready:
                    return waitingCount > 0 ? $"전송대기 (대기열 {waitingCount}명)" : "전송대기";
                case SenderFileStatus.Transferring:
                    return activeCount > 1 ? $"전송중 ({activeCount}명)" : "전송중";
                case SenderFileStatus.PausedBySender:
                    return "송신자일시정지";
                case SenderFileStatus.CancelledBySender:
                    return "송신취소";
                case SenderFileStatus.Expired:
                    return "유효시간만료";
                case SenderFileStatus.FileMissing:
                    return "파일없음";
                case SenderFileStatus.PausedByReceiver:
                    return $"수신자일시정지{who}";
                case SenderFileStatus.CancelledByReceiver:
                    return $"수신자취소{who}";
                case SenderFileStatus.CompletedByReceiver:
                    return $"수신자완료{who}";
                case SenderFileStatus.DisconnectedByReceiver:
                    return $"수신자중지/연결끊김{who}";
                default:
                    return "미등록";
            }
        }

        private void RecordReceiverTransientEvent(RegisteredFileItem fileItem, SenderFileStatus transientStatus, string peerId, string peerName)
        {
            if (fileItem == null) return;

            TimeSpan displayDuration = ReceiverEventDisplayDuration;
            if (displayDuration <= TimeSpan.Zero)
                return;

            long seq;
            lock (fileItem.StatusLock)
            {
                seq = ++fileItem.TransientSeq;
                fileItem.TransientStatus = transientStatus;
                fileItem.TransientPeerId = peerId;
                fileItem.TransientPeerName = peerName;
                fileItem.TransientExpireUtc = DateTime.UtcNow.Add(displayDuration);
            }

            // 지정된 시간(기본 5초) 후 더 최신 이벤트가 없다면 자동으로 기본 상태(전송대기 / 전송중 등)로 복귀하여 OnProgress 발생
            _ = Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(displayDuration).ConfigureAwait(false);
                    bool reverted = false;
                    lock (fileItem.StatusLock)
                    {
                        if (fileItem.TransientSeq == seq && fileItem.TransientStatus.HasValue)
                        {
                            fileItem.TransientStatus = null;
                            reverted = true;
                        }
                    }

                    if (reverted && _registeredFiles.ContainsKey(fileItem.FileKey))
                    {
                        RaiseSenderFileStatusProgress(fileItem, isRevertEvent: true);
                    }
                }
                catch { }
            });
        }

        private void ClearTransientEvent(RegisteredFileItem fileItem, string onlyIfPeerId = null)
        {
            if (fileItem == null) return;
            lock (fileItem.StatusLock)
            {
                if (!string.IsNullOrEmpty(onlyIfPeerId) &&
                    !string.Equals(fileItem.TransientPeerId, onlyIfPeerId, StringComparison.OrdinalIgnoreCase))
                {
                    return;
                }
                fileItem.TransientSeq++;
                fileItem.TransientStatus = null;
            }
        }

        private static TransferStatus MapSenderFileStatusToTransferStatus(SenderFileStatus status)
        {
            switch (status)
            {
                case SenderFileStatus.Transferring: return TransferStatus.Transferring;
                case SenderFileStatus.PausedBySender: return TransferStatus.PausedBySender;
                case SenderFileStatus.CancelledBySender: return TransferStatus.Cancelled;
                case SenderFileStatus.Expired: return TransferStatus.Expired;
                case SenderFileStatus.FileMissing: return TransferStatus.FileMissing;
                case SenderFileStatus.PausedByReceiver: return TransferStatus.Paused;
                case SenderFileStatus.CancelledByReceiver: return TransferStatus.Cancelled;
                case SenderFileStatus.CompletedByReceiver: return TransferStatus.Completed;
                case SenderFileStatus.DisconnectedByReceiver: return TransferStatus.Disconnected;
                default: return TransferStatus.Ready;
            }
        }

        /// <summary>
        /// 파일 대표 상태(예: 5초 임시 표기 종료 후 기본 상태 복귀, 또는 활성 세션이 없을 때 송신자 일시정지/취소)를
        /// 별도 이벤트 없이 기존 OnProgress로 함께 통지합니다.
        /// </summary>
        private void RaiseSenderFileStatusProgress(RegisteredFileItem fileItem, bool isRevertEvent = false)
        {
            if (fileItem == null) return;
            var st = BuildSenderFileStatusInfo(fileItem);
            TransferStatus mappedStatus = MapSenderFileStatusToTransferStatus(st.Status);
            string msg = isRevertEvent ? $"송신자 상태 복귀: {st.StatusText}" : st.StatusText;

            OnProgress?.Invoke(this, new TransferProgressEventArgs
            {
                SessionKey = fileItem.FileKey,
                ChId = fileItem.ChId,
                MsgId = fileItem.MsgId,
                FileName = fileItem.FileName,
                PeerId = st.LastEventPeerId ?? "",
                PeerName = st.LastEventPeerName ?? "",
                CurrentChunkIndex = 0,
                TotalChunks = fileItem.TotalChunks,
                ChunkSize = fileItem.ChunkSize,
                TransferredBytes = 0,
                TotalBytes = fileItem.FileSize,
                Status = mappedStatus,
                ErrorCode = st.Status == SenderFileStatus.Expired ? P2PErrorCode.FileExpired : P2PErrorCode.None,
                ExpireTimeUtc = fileItem.ExpireTimeUtc,
                Message = msg,
                SenderStatus = st.Status,
                SenderBaseStatus = st.BaseStatus,
                SenderStatusText = st.StatusText,
                ActiveTransferringCount = st.ActiveTransferringCount,
                IsSenderStatusRevertEvent = isRevertEvent
            });
        }

        /// <summary>
        /// 송신자 측에서 모든 수신자(또는 특정 chId/msgId의 모든 수신자)의 전송을 일시정지합니다.
        /// 1) 이미 전송 중인 수신자에게 P2PCommand.Pause("PAUSED_BY_SENDER")를 보내 즉시 일시정지합니다.
        /// 2) 등록된 파일(또는 전체 송신 상태)에도 일시정지 상태를 기록하여, 일시정지 중에 새로 접속하는 수신자 요청도
        ///    다운로드되지 않고 즉시 PausedBySender 상태가 전달되도록 합니다.
        /// (단, 이미 유효시간이 만료된 진행 중인 전송은 일시정지 불가)
        /// </summary>
        public void PauseTransfer(string chId = null, string msgId = null)
        {
            bool isGlobal = string.IsNullOrEmpty(chId) && string.IsNullOrEmpty(msgId);
            if (isGlobal)
            {
                IsAllPausedBySender = true;
            }

            int pausedFileCount = 0;
            foreach (var f in _registeredFiles.Values)
            {
                if (!string.IsNullOrEmpty(chId) && !f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                if (!string.IsNullOrEmpty(msgId) && !f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

                if (f.IsExpired)
                {
                    if (!isGlobal)
                    {
                        RaiseError(P2PErrorCode.FileExpired, f.ChId, f.MsgId, null, null,
                            $"유효시간이 만료된 파일('{f.FileName}')은 일시정지할 수 없습니다.");
                    }
                    continue;
                }

                f.IsPausedBySender = true;
                ClearTransientEvent(f);
                pausedFileCount++;
            }

            int pausedSessionCount = 0;
            foreach (var kv in _activeSessions)
            {
                var s = kv.Value;
                if (s.IsCancelled) continue;
                if (!string.IsNullOrEmpty(chId) && !s.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                if (!string.IsNullOrEmpty(msgId) && !s.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

                // 유효시간(30분)이 이미 만료되어 진행 중인 전송은 일시정지 차단 (만료된 건은 계속 진행만 허용)
                if (s.FileItem != null && s.FileItem.IsExpired)
                {
                    RaiseError(P2PErrorCode.FileExpired, s.ChId, s.MsgId, s.PeerId, s.PeerName,
                        $"유효시간이 만료된 파일('{s.FileItem.FileName}')은 진행 중인 전송을 일시정지할 수 없습니다. (완료까지 계속 진행됨)");
                    continue;
                }

                if (s.IsPausedBySender) continue;

                // 1) 먼저 플래그를 세워 전송 스레드가 추가 DataChunk를 보내지 않도록 정지
                s.IsPausedBySender = true;
                pausedSessionCount++;

                // 2) WriteLock을 거쳐 수신자에게 PAUSED_BY_SENDER 제어 명령 전송 (DataChunk 뒤에 순서대로 도착 보장)
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await SendSessionControlAsync(s, P2PCommand.Pause, s.LastChunkIndex, "PAUSED_BY_SENDER", CancellationToken.None, P2PFrameFlags.SenderControl).ConfigureAwait(false);
                    }
                    catch { }
                });

                Log($"[송신자 일시정지] -> 수신자 {s.PeerName}({s.PeerId}) | chID:'{s.ChId}', msgID:'{s.MsgId}' 일시정지 알림 전송 (패킷 {s.LastChunkIndex}/{s.FileItem?.TotalChunks})");
                if (s.FileItem != null)
                {
                    RaiseProgress(s.SessionKey, s.FileItem, s.PeerId, s.PeerName, s.LastChunkIndex, TransferStatus.PausedBySender, "송신자에 의해 일시정지됨");
                }
            }

            string scopeText = isGlobal ? "전체 송신" : $"chID:'{chId}', msgID:'{msgId}'";
            Log($"[송신자 일시정지 적용] {scopeText}이 일시정지 상태로 설정되었습니다. (등록파일 {pausedFileCount}건 / 활성세션 {pausedSessionCount}건 - 이후 신규 수신 요청도 PausedBySender로 보류됨)");

            if (pausedSessionCount == 0 && pausedFileCount > 0)
            {
                foreach (var f in _registeredFiles.Values)
                {
                    if (!string.IsNullOrEmpty(chId) && !f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                    if (!string.IsNullOrEmpty(msgId) && !f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                    if (f.IsPausedBySender) RaiseSenderFileStatusProgress(f);
                }
            }
        }

        /// <summary>
        /// 송신자가 일시정지(PausedBySender)했던 모든 수신자(또는 특정 chId/msgId의 수신자)의 전송을 재개합니다.
        /// (단, 일시정지 중에 유효시간이 만료되었다면 재개를 차단하고 Expired 상태로 종료합니다.)
        /// </summary>
        public void ResumeTransfer(string chId = null, string msgId = null)
        {
            bool isGlobal = string.IsNullOrEmpty(chId) && string.IsNullOrEmpty(msgId);
            if (isGlobal)
            {
                IsAllPausedBySender = false;
            }

            int resumedFileCount = 0;
            foreach (var f in _registeredFiles.Values)
            {
                if (!string.IsNullOrEmpty(chId) && !f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                if (!string.IsNullOrEmpty(msgId) && !f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                if (f.IsPausedBySender)
                {
                    f.IsPausedBySender = false;
                    ClearTransientEvent(f);
                    resumedFileCount++;
                }
            }

            int resumedSessionCount = 0;
            foreach (var kv in _activeSessions)
            {
                var s = kv.Value;
                if (s.IsCancelled || !s.IsPausedBySender) continue;
                if (!string.IsNullOrEmpty(chId) && !s.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                if (!string.IsNullOrEmpty(msgId) && !s.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

                // 유효시간 만료 시 이어받기/재개 차단!
                if (s.FileItem != null && s.FileItem.IsExpired)
                {
                    s.IsTerminatedByControl = true;
                    string expMsg = $"유효시간(30분)이 만료되어 전송을 재개할 수 없습니다. (chID:'{s.ChId}', msgID:'{s.MsgId}', 파일명:'{s.FileItem.FileName}')";
                    RaiseError(P2PErrorCode.FileExpired, s.ChId, s.MsgId, s.PeerId, s.PeerName, expMsg);
                    RaiseProgress(s.SessionKey, s.FileItem, s.PeerId, s.PeerName, s.LastChunkIndex, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            await SendSessionControlAsync(s, P2PCommand.Error, s.LastChunkIndex, "EXPIRED:" + expMsg, CancellationToken.None).ConfigureAwait(false);
                        }
                        catch { }
                        try { s.Cts?.Cancel(); } catch { }
                    });
                    continue;
                }

                resumedSessionCount++;
                // 1) WriteLock으로 Resume 명령을 먼저 전송한 뒤 IsPausedBySender 해제 (Resume 뒤에 QueueReady/DataChunk 도착 보장)
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await SendSessionControlAsync(s, P2PCommand.Resume, s.LastChunkIndex, "RESUMED_BY_SENDER", CancellationToken.None, P2PFrameFlags.SenderControl).ConfigureAwait(false);
                    }
                    catch { }
                    finally
                    {
                        s.IsPausedBySender = false;
                    }
                });

                Log($"[송신자 전송 재개] -> 수신자 {s.PeerName}({s.PeerId}) | chID:'{s.ChId}', msgID:'{s.MsgId}' 전송 재개 알림 전송");
                if (s.FileItem != null)
                {
                    TransferStatus nextStatus = s.IsPausedByReceiver ? TransferStatus.Paused : TransferStatus.Transferring;
                    string nextMsg = s.IsPausedByReceiver ? "송신자 일시정지 해제 (수신자 일시정지 유지 중)" : "송신자가 전송을 재개함";
                    RaiseProgress(s.SessionKey, s.FileItem, s.PeerId, s.PeerName, s.LastChunkIndex, nextStatus, nextMsg);
                }
            }

            if (resumedFileCount > 0 || resumedSessionCount > 0 || isGlobal)
            {
                string scopeText = isGlobal ? "전체 송신" : $"chID:'{chId}', msgID:'{msgId}'";
                Log($"[송신자 일시정지 해제] {scopeText} 일시정지가 해제되었습니다. (등록파일 {resumedFileCount}건 / 활성세션 {resumedSessionCount}건 재개)");
                if (resumedSessionCount == 0 && resumedFileCount > 0)
                {
                    foreach (var f in _registeredFiles.Values)
                    {
                        if (!string.IsNullOrEmpty(chId) && !f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                        if (!string.IsNullOrEmpty(msgId) && !f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                        RaiseSenderFileStatusProgress(f);
                    }
                }
            }
            else
            {
                Log("[송신자 재개 안내] 송신자가 일시정지한 파일이나 활성 전송 세션이 없습니다.");
            }
        }

        /// <summary>
        /// 송신자 측에서 특정 채널ID(chId) + 파일ID(msgId) 또는 특정 사번(peerId)의 전송을 취소합니다.
        /// </summary>
        public void CancelTransfer(string chId, string msgId, string peerId = null)
        {
            int cancelledFileCount = 0;
            if (string.IsNullOrEmpty(peerId))
            {
                foreach (var f in _registeredFiles.Values)
                {
                    if ((string.IsNullOrEmpty(chId) || f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) &&
                        (string.IsNullOrEmpty(msgId) || f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)))
                    {
                        f.IsCancelledBySender = true;
                        f.IsPausedBySender = false;
                        ClearTransientEvent(f);
                        cancelledFileCount++;
                    }
                }
            }

            int count = 0;
            foreach (var kv in _activeSessions)
            {
                var s = kv.Value;
                if ((string.IsNullOrEmpty(chId) || s.ChId == chId) &&
                    (string.IsNullOrEmpty(msgId) || s.MsgId == msgId) &&
                    (string.IsNullOrEmpty(peerId) || s.PeerId == peerId))
                {
                    count++;
                    s.IsCancelled = true;
                    try
                    {
                        SendSessionControlAsync(s, P2PCommand.Cancel, s.LastChunkIndex, "송신자에 의해 취소됨", CancellationToken.None).Wait(150);
                    }
                    catch { }
                    try { s.Cts?.Cancel(); } catch { }

                    Log($"[송신 취소] chID='{s.ChId}', msgID='{s.MsgId}', 수신자={s.PeerName}({s.PeerId}) 전송 취소됨.");
                    if (s.FileItem != null)
                    {
                        RaiseProgress(s.SessionKey, s.FileItem, s.PeerId, s.PeerName, s.LastChunkIndex, TransferStatus.Cancelled, "송신자에 의해 취소됨");
                    }
                }
            }

            if (count == 0 && cancelledFileCount > 0 && string.IsNullOrEmpty(peerId))
            {
                foreach (var f in _registeredFiles.Values)
                {
                    if ((string.IsNullOrEmpty(chId) || f.ChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) &&
                        (string.IsNullOrEmpty(msgId) || f.MsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)))
                    {
                        RaiseSenderFileStatusProgress(f);
                    }
                }
            }

            if (count == 0 && cancelledFileCount == 0)
            {
                Log($"[송신 취소 안내] 현재 등록되거나 전송 중인 해당 항목(chID:'{chId}', msgID:'{msgId}')이 없습니다.");
            }
            else if (count == 0 && cancelledFileCount > 0)
            {
                Log($"[송신 취소] chID='{chId}', msgID='{msgId}' 송신 취소 상태로 변경되었습니다.");
            }
        }

        private async Task AcceptClientsLoopAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested && _isRunning)
            {
                try
                {
                    TcpClient client = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);
                    _ = Task.Run(() => HandleClientSessionAsync(client, ct));
                }
                catch
                {
                    if (ct.IsCancellationRequested || !_isRunning) break;
                }
            }
        }

        private async Task HandleClientSessionAsync(TcpClient tcpClient, CancellationToken serverCt)
        {
            string sessionKey = Guid.NewGuid().ToString("N");
            string peerId = "";
            string peerName = "";
            string chId = "";
            string msgId = "";
            RegisteredFileItem fileItem = null;
            ClientSession session = null;
            bool slotAcquired = false;

            using (tcpClient)
            {
                tcpClient.NoDelay = true;
                var sessionCts = CancellationTokenSource.CreateLinkedTokenSource(serverCt);
                CancellationToken ct = sessionCts.Token;

                try
                {
                    NetworkStream stream = tcpClient.GetStream();

                    // 0. ECDH 일회용 키 교환 -> 이후 모든 메타데이터(이름/파일명) 및 파일 데이터는 자동 AES-256 + HMAC-128 암호화!
                    using (var crypto = await P2PCryptoSession.CreateAsServerAsync(stream, ct).ConfigureAwait(false))
                    {
                        // 1. 수신자로부터 Handshake 또는 QueryMetaOnly 패킷 수신 (자동 복호화됨)
                        P2PFrame hsFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                        if (hsFrame == null || (hsFrame.Command != P2PCommand.Handshake && hsFrame.Command != P2PCommand.QueryMetaOnly))
                            return;

                        bool isMetaQueryOnly = (hsFrame.Command == P2PCommand.QueryMetaOnly);
                        var req = FrameStreamHelper.DeserializeJson<HandshakeRequest>(hsFrame.GetPayloadText());
                        if (req == null)
                        {
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Error, 0, "INVALID_PARAM:요청 데이터(Handshake)가 올바르지 않습니다.", ct).ConfigureAwait(false);
                            return;
                        }

                        peerId = string.IsNullOrWhiteSpace(req.PeerId) ? "UnknownID" : req.PeerId.Trim();
                        peerName = string.IsNullOrWhiteSpace(req.PeerName) ? "UnknownName" : req.PeerName.Trim();
                        chId = string.IsNullOrWhiteSpace(req.ChId) ? "DEFAULT_CH" : req.ChId.Trim();
                        msgId = (req.MsgId ?? "").Trim();
                        int startChunk = hsFrame.ChunkIndex;

                        if (!isMetaQueryOnly)
                        {
                            Log($"[수신자 요청 확인 (ECDH+AES256)] 사번(peerID)='{peerId}', 이름(peerName)='{peerName}', 채널ID(chID)='{chId}', 파일ID(msgID)='{msgId}'");
                        }

                        // 2. 요청한 (chId + msgId) 파일이 RegisterFile로 등록되어 있는지 확인
                        string fileKey = BuildFileKey(chId, msgId);
                        if (!_registeredFiles.TryGetValue(fileKey, out fileItem))
                        {
                            string unregMsg = $"송신자 서버에 등록(RegisterFile)되지 않은 파일입니다. (요청한 chID:'{chId}', msgID:'{msgId}')";
                            RaiseError(P2PErrorCode.UnregisteredFileRequested, chId, msgId, peerId, peerName,
                                $"수신자 {peerName}({peerId})가 미등록 파일(chID:'{chId}', msgID:'{msgId}')을 요청하여 거부했습니다.");
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Error, 0, "UNREGISTERED:" + unregMsg, ct).ConfigureAwait(false);
                            return;
                        }

                        // 2-1. 송신자가 이미 취소한 파일인지 확인
                        if (fileItem.IsCancelledBySender)
                        {
                            string cancelMsg = $"송신자에 의해 전송이 취소된 파일입니다. (chID:'{chId}', msgID:'{msgId}', 파일명:'{fileItem.FileName}')";
                            Log($"[송신 취소 파일 요청 거부] 수신자 {peerName}({peerId}) | {cancelMsg}");
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Cancel, 0, cancelMsg, ct).ConfigureAwait(false);
                            return;
                        }

                        // 3. 30분 유효시간 만료 여부 확인
                        if (fileItem.IsExpired)
                        {
                            string expMsg = $"파일의 유효시간(30분)이 만료되어 전송할 수 없습니다. (chID:'{chId}', msgID:'{msgId}', 파일명:'{fileItem.FileName}')";
                            RaiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
                            if (!isMetaQueryOnly)
                            {
                                RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
                            }
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Error, 0, "EXPIRED:" + expMsg, ct).ConfigureAwait(false);
                            return;
                        }

                        // 4. 등록 당시에는 있었으나 현재 디스크에서 원본 파일이 삭제/이동된 경우
                        if (!File.Exists(fileItem.LocalSourcePath))
                        {
                            string missingMsg = $"송신자 PC에서 원본 파일('{fileItem.FileName}')을 찾을 수 없습니다. 파일이 삭제되었거나 이동되었습니다.";
                            RaiseError(P2PErrorCode.SourceFileNotFound, chId, msgId, peerId, peerName, missingMsg);
                            if (!isMetaQueryOnly)
                            {
                                RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.FileMissing, missingMsg, true, P2PErrorCode.SourceFileNotFound);
                            }
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Error, 0, "FILE_MISSING:" + missingMsg, ct).ConfigureAwait(false);
                            return;
                        }

                        // 5. 수신자에게 파일 메타데이터(HandshakeAck) 전송 (자동 AES-256 암호화)
                        bool initiallyPausedBySender = fileItem.IsPausedBySender;
                        var ackMeta = new HandshakeResponse
                        {
                            ChId = fileItem.ChId,
                            MsgId = fileItem.MsgId,
                            FileName = fileItem.FileName,
                            FileSize = fileItem.FileSize,
                            ChunkSize = fileItem.ChunkSize,
                            TotalChunks = fileItem.TotalChunks,
                            CreatedUtcTicks = fileItem.CreatedUtcTicks,
                            ExpireUtcTicks = fileItem.ExpireUtcTicks,
                            IsPausedBySender = initiallyPausedBySender
                        };

                        if (isMetaQueryOnly)
                        {
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.HandshakeAck, 0, FrameStreamHelper.SerializeJson(ackMeta), ct).ConfigureAwait(false);
                            return;
                        }

                        session = new ClientSession
                        {
                            SessionKey = sessionKey,
                            PeerId = peerId,
                            PeerName = peerName,
                            ChId = chId,
                            MsgId = msgId,
                            FileItem = fileItem,
                            LastChunkIndex = startChunk,
                            Client = tcpClient,
                            Stream = stream,
                            Crypto = crypto,
                            Cts = sessionCts,
                            IsPausedBySender = initiallyPausedBySender
                        };
                        _activeSessions[sessionKey] = session;

                        await SendSessionControlAsync(session, P2PCommand.HandshakeAck, startChunk, FrameStreamHelper.SerializeJson(ackMeta), ct).ConfigureAwait(false);

                        // 5-1. 송신자가 이미 일시정지한 상태에서 수신자가 요청한 경우:
                        //      패킷을 전송하지 않고 즉시 PausedBySender 상태를 수신자에게 전달한 뒤 송신자가 재개할 때까지 대기
                        if (session.IsPausedBySender)
                        {
                            await SendSessionControlAsync(session, P2PCommand.Pause, startChunk, "PAUSED_BY_SENDER", ct, P2PFrameFlags.SenderControl).ConfigureAwait(false);
                            Log($"[송신자 일시정지 중 요청 보류] 사번:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' ({fileItem.FileName}) - 송신자가 일시정지 상태이므로 수신을 보류하고 PausedBySender 상태를 전달했습니다.");
                            RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.PausedBySender, "송신자에 의해 일시정지됨 (재개 대기 중)");

                            while (session.IsPausedBySender && !ct.IsCancellationRequested && !session.IsCancelled)
                            {
                                if (tcpClient.Available > 0)
                                {
                                    P2PFrame preFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                                    if (preFrame == null)
                                        throw new IOException("송신자 일시정지 대기 중 수신자와의 연결이 끊어졌습니다.");

                                    if (preFrame.Command == P2PCommand.Cancel)
                                    {
                                        session.IsCancelled = true;
                                        Log($"[수신자 취소] 수신자 {peerName}({peerId}) | chID:{chId} | msgID:{msgId} 일시정지 대기 중 전송을 취소했습니다.");
                                        RecordReceiverTransientEvent(fileItem, SenderFileStatus.CancelledByReceiver, peerId, peerName);
                                        RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Cancelled, "수신자가 취소함");
                                        return;
                                    }
                                }
                                else if (IsSocketDisconnected(tcpClient))
                                {
                                    throw new IOException("송신자 일시정지 대기 중 수신자와의 연결이 끊어졌습니다.");
                                }

                                await Task.Delay(50, ct).ConfigureAwait(false);
                            }

                            if (session.IsCancelled || ct.IsCancellationRequested)
                                return;

                            // 일시정지 대기 중 유효시간이 만료되었는지 재확인
                            if (fileItem.IsExpired)
                            {
                                session.IsTerminatedByControl = true;
                                string expMsg = $"유효시간(30분)이 만료되어 전송을 시작할 수 없습니다. (chID:'{chId}', msgID:'{msgId}', 파일명:'{fileItem.FileName}')";
                                RaiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
                                RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
                                await SendSessionControlAsync(session, P2PCommand.Error, startChunk, "EXPIRED:" + expMsg, CancellationToken.None).ConfigureAwait(false);
                                return;
                            }
                        }

                        // 6. 동시 전송 제한 확인 (초과 시 WaitQueue 명령 보내고 슬롯이 빌 때까지 대기)
                        if (!TryAcquireSlot(out TaskCompletionSource<bool> waiterTcs))
                        {
                            Log($"[수신 대기열 진입] 사번:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' - 동시 전송 제한({MaxConcurrentReceivers}개) 초과로 대기 중...");
                            RaiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.WaitingQueue, "동시 전송 제한 대기 중");
                            await SendSessionControlAsync(session, P2PCommand.WaitQueue, startChunk, "동시 전송 제한 대기 중...", ct).ConfigureAwait(false);

                            using (ct.Register(() => waiterTcs.TrySetCanceled()))
                            {
                                await waiterTcs.Task.ConfigureAwait(false);
                            }
                        }
                        slotAcquired = true;
                        session.IsSlotAcquired = true;

                        // 7. 대기열 통과 -> QueueReady 전송
                        Log($"[전송 시작 승인] 사번:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' ({fileItem.FileName}) 스트리밍 전송 대기 중...");
                        await SendSessionControlAsync(session, P2PCommand.QueueReady, startChunk, "READY", ct).ConfigureAwait(false);

                        // 8. 제어 수신 스레드(Read)와 파일 스트리밍 전송 스레드(Send) 분리
                        tcpClient.SendBufferSize = 256 * 1024;
                        Task streamTask = null;
                        Exception streamException = null;
                        var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

                        try
                        {
                            while (!ct.IsCancellationRequested && !session.IsCancelled)
                            {
                                P2PFrame reqFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                                if (reqFrame == null)
                                {
                                    if (streamException != null) throw streamException;
                                    throw new IOException("수신자와의 네트워크 연결이 비정상적으로 끊어졌습니다.");
                                }

                                switch (reqFrame.Command)
                                {
                                    case P2PCommand.RequestChunk:
                                        {
                                            int requestedStartChunk = reqFrame.ChunkIndex;
                                            if (requestedStartChunk < 0 || requestedStartChunk >= fileItem.TotalChunks)
                                            {
                                                await SendSessionControlAsync(session, P2PCommand.Error, requestedStartChunk, $"INVALID_CHUNK:잘못된 시작 패킷 번호({requestedStartChunk}) 요청됨", ct).ConfigureAwait(false);
                                                break;
                                            }

                                            // 최초 1회 시작 패킷 번호를 받으면 스트리밍 전송 스레드 기동
                                            if (streamTask == null)
                                            {
                                                Log($"[스트리밍 송신 시작] -> {peerName}({peerId}) | chID:{chId} | msgID:{msgId} ({fileItem.FileName}) | 시작패킷:{requestedStartChunk}번 ~ {fileItem.TotalChunks - 1}번 (총 {fileItem.TotalChunks}패킷)");
                                                streamTask = Task.Run(async () =>
                                                {
                                                    try
                                                    {
                                                        await StreamFileChunksAsync(session, requestedStartChunk, streamCts.Token).ConfigureAwait(false);
                                                    }
                                                    catch (OperationCanceledException) { }
                                                    catch (Exception ex)
                                                    {
                                                        streamException = ex;
                                                        try { sessionCts.Cancel(); } catch { }
                                                    }
                                                });
                                            }
                                        }
                                        break;

                                    case P2PCommand.Pause:
                                        if (fileItem.IsExpired)
                                        {
                                            Log($"[일시정지 거부] 수신자 {peerName}({peerId}) | chID:{chId}, msgID:{msgId} - 유효시간 만료된 파일은 일시정지할 수 없습니다.");
                                            break;
                                        }
                                        session.IsPausedByReceiver = true;
                                        Log($"[수신자 일시정지] 수신자 {peerName}({peerId}) | chID:{chId} | msgID:{msgId} 일시정지됨 (패킷 {reqFrame.ChunkIndex}/{fileItem.TotalChunks})");
                                        RecordReceiverTransientEvent(fileItem, SenderFileStatus.PausedByReceiver, peerId, peerName);
                                        RaiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.ChunkIndex,
                                            session.IsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused,
                                            session.IsPausedBySender ? "송신자 및 수신자 모두 일시정지됨" : "수신자가 일시정지함");
                                        break;

                                    case P2PCommand.Resume:
                                        if (fileItem.IsExpired)
                                        {
                                            string expMsg = $"유효시간(30분)이 만료되어 이어받기를 재개할 수 없습니다. (chID:'{chId}', msgID:'{msgId}')";
                                            RaiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
                                            RaiseProgress(sessionKey, fileItem, peerId, peerName, session.LastChunkIndex, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
                                            await SendSessionControlAsync(session, P2PCommand.Error, session.LastChunkIndex, "EXPIRED:" + expMsg, ct).ConfigureAwait(false);
                                            return;
                                        }
                                        session.IsPausedByReceiver = false;
                                        ClearTransientEvent(fileItem, onlyIfPeerId: peerId);
                                        Log($"[수신자 전송 재개] 수신자 {peerName}({peerId}) | chID:{chId} | msgID:{msgId} 전송 재개 요청됨 (패킷 {reqFrame.ChunkIndex}번~)");
                                        if (session.IsPausedBySender)
                                        {
                                            RaiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.ChunkIndex, TransferStatus.PausedBySender, "송신자에 의해 일시정지 상태 유지 중");
                                        }
                                        else
                                        {
                                            RaiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.ChunkIndex, TransferStatus.Transferring, "전송 재개됨");
                                        }
                                        break;

                                    case P2PCommand.Cancel:
                                        session.IsCancelled = true;
                                        try { streamCts.Cancel(); } catch { }
                                        Log($"[수신자 취소] 수신자 {peerName}({peerId}) | chID:{chId} | msgID:{msgId} 전송을 취소했습니다.");
                                        RecordReceiverTransientEvent(fileItem, SenderFileStatus.CancelledByReceiver, peerId, peerName);
                                        RaiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.ChunkIndex, TransferStatus.Cancelled, "수신자가 취소함");
                                        return;

                                    case P2PCommand.FileCompleted:
                                        session.IsCompleted = true;
                                        try { streamCts.Cancel(); } catch { }
                                        Log($"[송신 완료] -> {peerName}({peerId}) | chID:{chId} | msgID:{msgId} ({fileItem.FileName}) 모든 패킷({fileItem.TotalChunks}개) 전송 및 병합 완료!");
                                        RecordReceiverTransientEvent(fileItem, SenderFileStatus.CompletedByReceiver, peerId, peerName);
                                        RaiseProgress(sessionKey, fileItem, peerId, peerName, fileItem.TotalChunks, TransferStatus.Completed, "전송 완료");
                                        return;
                                }
                            }
                        }
                        catch (OperationCanceledException) when (streamException != null)
                        {
                            throw streamException;
                        }
                        finally
                        {
                            try { streamCts.Cancel(); } catch { }
                            if (streamTask != null)
                            {
                                try { await streamTask.ConfigureAwait(false); } catch { }
                            }
                            streamCts.Dispose();
                        }

                        if (streamException != null)
                        {
                            throw streamException;
                        }
                    }
                }
                catch (Exception ex)
                {
                    if (session != null) session.IsDisconnected = true;
                    if (fileItem != null && (session == null || (!session.IsCancelled && !session.IsTerminatedByControl)))
                    {
                        int lastIdx = session != null ? session.LastChunkIndex : 0;
                        double savedPct = fileItem.TotalChunks > 0 ? (lastIdx * 100.0 / fileItem.TotalChunks) : 0.0;
                        bool isIntegrityOrProto = ex is InvalidDataException;
                        P2PErrorCode errCode = isIntegrityOrProto ? P2PErrorCode.IntegrityCheckFailed : P2PErrorCode.NetworkDisconnected;
                        TransferStatus errStatus = isIntegrityOrProto ? TransferStatus.Error : TransferStatus.Disconnected;

                        string errMsg = isIntegrityOrProto
                            ? $"송신 중 데이터 무결성/프로토콜 오류 발생: {ex.Message} ({savedPct:0.0}%, {lastIdx}/{fileItem.TotalChunks} 패킷)"
                            : $"수신자와의 네트워크 연결이 끊어졌습니다: {ex.Message} (전송 완료된 진행률: {savedPct:0.0}%, {lastIdx}/{fileItem.TotalChunks} 패킷 - 재접속 시 이어보내기 가능)";

                        RaiseError(errCode, chId, msgId, peerId, peerName, errMsg, ex);
                        RecordReceiverTransientEvent(fileItem, SenderFileStatus.DisconnectedByReceiver, peerId, peerName);
                        RaiseProgress(sessionKey, fileItem, peerId, peerName, lastIdx, errStatus, errMsg, true, errCode);
                    }
                }
                finally
                {
                    _activeSessions.TryRemove(sessionKey, out _);
                    if (slotAcquired)
                    {
                        ReleaseSlot();
                    }
                }
            }
        }

        /// <summary>
        /// [전송 전용 스레드]
        /// 수신자가 최초로 요청한 시작 패킷 번호(startChunk)부터 마지막 패킷까지
        /// 추가 요청을 기다리지 않고 연속으로(Streaming) 암호화 + SHA-256 패킷을 고속 전송합니다.
        /// (Pause / Resume / Cancel / SpeedLimit 변경도 전송 중 즉시 반영됨)
        /// </summary>
        private async Task StreamFileChunksAsync(ClientSession session, int startChunk, CancellationToken ct)
        {
            var fileItem = session.FileItem;
            byte[] readBuf = new byte[fileItem.ChunkSize];

            var throttleSw = System.Diagnostics.Stopwatch.StartNew();
            long bytesSentForThrottle = 0;
            int lastSpeedLimit = SpeedLimitKbps;

            using (var fs = new FileStream(fileItem.LocalSourcePath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, useAsync: true))
            {
                long startOffset = (long)startChunk * fileItem.ChunkSize;
                if (startOffset > 0 && startOffset < fileItem.FileSize)
                {
                    fs.Seek(startOffset, SeekOrigin.Begin);
                }

                for (int chunkIdx = startChunk; chunkIdx < fileItem.TotalChunks; chunkIdx++)
                {
                    ct.ThrowIfCancellationRequested();
                    if (session.IsCancelled) break;

                    // 일시정지 상태(송신자 일시정지 또는 수신자 일시정지)이면 해제될 때까지 대기
                    if (session.IsEffectivelyPaused)
                    {
                        while (session.IsEffectivelyPaused && !ct.IsCancellationRequested && !session.IsCancelled)
                        {
                            await Task.Delay(50, ct).ConfigureAwait(false);
                        }
                        if (session.IsCancelled || ct.IsCancellationRequested) break;

                        // 재개 시 속도 제한 계산 기준 초기화
                        throttleSw.Restart();
                        bytesSentForThrottle = 0;
                    }

                    int bytesRead = 0;
                    if (fileItem.FileSize > 0)
                    {
                        long remaining = fileItem.FileSize - ((long)chunkIdx * fileItem.ChunkSize);
                        int expectedRead = (int)Math.Min(fileItem.ChunkSize, Math.Max(0, remaining));
                        while (bytesRead < expectedRead)
                        {
                            int r = await fs.ReadAsync(readBuf, bytesRead, expectedRead - bytesRead, ct).ConfigureAwait(false);
                            if (r == 0) break;
                            bytesRead += r;
                        }
                    }

                    // AES-256 전체 암호화 + HMAC-128 무결성 태그는 SendSessionFrameAsync 내부에서 자동 처리됨
                    await SendSessionFrameAsync(session, P2PCommand.DataChunk, chunkIdx, readBuf, 0, bytesRead, ct).ConfigureAwait(false);

                    int doneCount = chunkIdx + 1;
                    session.LastChunkIndex = doneCount;
                    double pct = fileItem.TotalChunks > 0 ? (doneCount * 100.0 / fileItem.TotalChunks) : 100.0;

                    // 누적 바이트 기반 정밀 속도 제한(KB/s) 적용
                    int currentLimit = SpeedLimitKbps;
                    if (currentLimit != lastSpeedLimit)
                    {
                        lastSpeedLimit = currentLimit;
                        throttleSw.Restart();
                        bytesSentForThrottle = 0;
                    }

                    if (currentLimit > 0 && bytesRead > 0)
                    {
                        bytesSentForThrottle += (bytesRead + FrameStreamHelper.HeaderSize);
                        double expectedSec = bytesSentForThrottle / (currentLimit * 1024.0);
                        double actualSec = throttleSw.Elapsed.TotalSeconds;
                        if (expectedSec > actualSec)
                        {
                            int delayMs = (int)((expectedSec - actualSec) * 1000);
                            if (delayMs > 1)
                            {
                                await Task.Delay(delayMs, ct).ConfigureAwait(false);
                            }
                        }
                    }

                    if (session.IsEffectivelyPaused)
                    {
                        TransferStatus pauseStatus = session.IsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused;
                        string pauseMsg = session.IsPausedBySender ? "송신자에 의해 일시정지됨" : "수신자가 일시정지함";
                        RaiseProgress(session.SessionKey, fileItem, session.PeerId, session.PeerName, doneCount, pauseStatus, pauseMsg, false);
                        continue;
                    }

                    // 0.5초(500ms, ProgressIntervalMs) 간격 또는 세션 첫 패킷 / 마지막 패킷일 때만 이벤트 및 로그 업데이트
                    long nowTicks = DateTime.UtcNow.Ticks;
                    double elapsedMs = (nowTicks - session.LastProgressTick) / (double)TimeSpan.TicksPerMillisecond;
                    bool shouldNotify = (chunkIdx == startChunk) || (doneCount == fileItem.TotalChunks) || (elapsedMs >= ProgressIntervalMs);

                    if (shouldNotify)
                    {
                        session.LastProgressTick = nowTicks;
                        Log($"[패킷 송신] -> {session.PeerName}({session.PeerId}) | chID:{session.ChId} | msgID:{session.MsgId} ({fileItem.FileName}) | 패킷 {doneCount}/{fileItem.TotalChunks} ({pct:0.0}%)");
                    }

                    RaiseProgress(session.SessionKey, fileItem, session.PeerId, session.PeerName, doneCount, TransferStatus.Transferring, $"전송 중 ({doneCount}/{fileItem.TotalChunks})", shouldNotify);
                }

                await session.Stream.FlushAsync(ct).ConfigureAwait(false);
            }
        }

        private static bool IsSocketDisconnected(TcpClient client)
        {
            try
            {
                if (client == null || client.Client == null || !client.Connected)
                    return true;
                return client.Client.Poll(0, SelectMode.SelectRead) && client.Available == 0;
            }
            catch
            {
                return true;
            }
        }

        private bool TryAcquireSlot(out TaskCompletionSource<bool> waiterTcs)
        {
            waiterTcs = null;
            lock (_queueLock)
            {
                if (_activeTransferCount < _maxConcurrentReceivers && _waitingQueue.Count == 0)
                {
                    _activeTransferCount++;
                    return true;
                }

                waiterTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                _waitingQueue.Enqueue(waiterTcs);
                return false;
            }
        }

        private void ReleaseSlot()
        {
            lock (_queueLock)
            {
                if (_activeTransferCount > 0)
                    _activeTransferCount--;
            }
            ProcessWaitingQueue();
        }

        private void ProcessWaitingQueue()
        {
            lock (_queueLock)
            {
                while (_activeTransferCount < _maxConcurrentReceivers && _waitingQueue.Count > 0)
                {
                    var next = _waitingQueue.Dequeue();
                    if (next.TrySetResult(true))
                    {
                        _activeTransferCount++;
                    }
                }
            }
        }

        private void Log(string msg)
        {
            OnLog?.Invoke($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
        }

        private void RaiseError(P2PErrorCode code, string chId, string msgId, string peerId, string peerName, string errorMessage, Exception ex = null)
        {
            Log($"[오류 - {code}] {errorMessage}");
            OnError?.Invoke(this, new P2PErrorEventArgs
            {
                ErrorCode = code,
                ChId = chId,
                MsgId = msgId,
                PeerId = peerId,
                PeerName = peerName,
                ErrorMessage = errorMessage,
                Exception = ex
            });
        }

        private void RaiseProgress(string sessionKey, RegisteredFileItem item, string peerId, string peerName, int completedChunks, TransferStatus status, string message, bool fireEvent = true, P2PErrorCode errorCode = P2PErrorCode.None)
        {
            string mapKey = $"{item.ChId}_{item.MsgId}_{peerId}";
            _transferStatusMap[mapKey] = new SenderTransferStatusItem
            {
                SessionKey = sessionKey,
                ChId = item.ChId,
                MsgId = item.MsgId,
                FileName = item.FileName,
                FileSize = item.FileSize,
                PeerId = peerId,
                PeerName = peerName,
                CurrentChunkIndex = completedChunks,
                TotalChunks = item.TotalChunks,
                Status = status,
                ExpireTimeUtc = item.ExpireTimeUtc
            };

            if (!fireEvent) return;

            long transferred = Math.Min(item.FileSize, (long)completedChunks * item.ChunkSize);
            var senderStatusInfo = BuildSenderFileStatusInfo(item);
            OnProgress?.Invoke(this, new TransferProgressEventArgs
            {
                SessionKey = sessionKey,
                ChId = item.ChId,
                MsgId = item.MsgId,
                FileName = item.FileName,
                PeerId = peerId,
                PeerName = peerName,
                CurrentChunkIndex = completedChunks,
                TotalChunks = item.TotalChunks,
                ChunkSize = item.ChunkSize,
                TransferredBytes = transferred,
                TotalBytes = item.FileSize,
                Status = status,
                ErrorCode = errorCode,
                ExpireTimeUtc = item.ExpireTimeUtc,
                Message = message,
                SenderStatus = senderStatusInfo.Status,
                SenderBaseStatus = senderStatusInfo.BaseStatus,
                SenderStatusText = senderStatusInfo.StatusText,
                ActiveTransferringCount = senderStatusInfo.ActiveTransferringCount
            });
        }

        public static string FormatBytes(long bytes)
        {
            string[] units = { "B", "KB", "MB", "GB" };
            double val = bytes;
            int idx = 0;
            while (val >= 1024 && idx < units.Length - 1)
            {
                val /= 1024;
                idx++;
            }
            return $"{val:0.##} {units[idx]}";
        }

        public void Dispose()
        {
            StopServer();
        }
    }
}
