using System;

namespace P2PTransferLib
{
    /// <summary>
    /// P2P 프로토콜 프레임 헤더의 명령/패킷 타입 (2 Bytes, ushort)
    /// </summary>
    public enum P2PCommand : ushort
    {
        KeyExchange = 0x0000,     // 양방향 최초 1회: ECDH 일회용 공개키 교환 (세션별 AES-256 + HMAC 키 생성)
        Handshake = 0x0001,       // 수신자 -> 송신자: peerId(사번), peerName(이름), chId(채널ID), msgId(파일ID) 전송 (AES-256 암호화)
        HandshakeAck = 0x0002,    // 송신자 -> 수신자: 등록된 파일 정보(파일명, 크기, 총패킷수, 패킷크기, 유효시간) 응답 (AES-256 암호화)
        WaitQueue = 0x0003,       // 송신자 -> 수신자: 동시 전송 제한 초과로 인한 대기 상태 알림
        QueueReady = 0x0004,      // 송신자 -> 수신자: 대기열 통과, 패킷 요청 시작 가능 알림
        RequestChunk = 0x0005,    // 수신자 -> 송신자: 시작 패킷 번호(StartChunkIndex) 1회 요청 (이어받기 위치 지정 후 송신자가 끝까지 연속 전송)
        Pause = 0x0006,           // 양방향: 일시정지 제어 명령
        Resume = 0x0007,          // 양방향: 전송 재개 제어 명령
        Cancel = 0x0008,          // 양방향: 전송 취소 제어 명령
        FileCompleted = 0x0009,   // 수신자 -> 송신자: 모든 패킷 수신 및 파일 병합 완료 통보
        Error = 0x000A,           // 송신자 -> 수신자: 미등록 chId/msgId, 유효시간 만료, 파일 없음 등 오류 통보
        QueryMetaOnly = 0x000B,   // 수신자 -> 송신자: 다운로드 시작 전 파일명/크기 메타데이터만 조회 (이어받기 퍼센트 사전 확인용)
        DataChunk = 0x0020        // 송신자 -> 수신자: 암호화된 파일 조각 데이터(64KB) + HMAC-128 인증 태그
    }

    /// <summary>
    /// P2P 프로토콜 프레임 헤더의 비트 플래그 (1 Byte)
    /// </summary>
    [Flags]
    public enum P2PFrameFlags : byte
    {
        None = 0x00,
        Encrypted = 0x01,     // 페이로드 AES-256-CBC 암호화 및 HMAC-SHA256-128 인증 적용됨
        Compressed = 0x02,    // 향후 압축 전송 확장용 예약 비트
        SenderControl = 0x04  // 송신자 측 제어 명령 표시 (예: 송신자 일시정지/재개)
    }

    /// <summary>
    /// 파일 전송 상태
    /// </summary>
    public enum TransferStatus
    {
        Ready,            // 송신 파일 등록됨 (수신 요청 대기 중)
        WaitingQueue,     // 동시 수신 제한 대기 중
        Transferring,     // 패킷 전송 중
        Paused,           // 수신자(본인)에 의해 일시정지됨
        PausedBySender,   // 송신자에 의해 일시정지됨
        Merging,          // 파일 병합 중
        Completed,        // 전송 완료
        Cancelled,        // 전송 취소됨
        Expired,          // 유효시간(30분) 만료됨 (신규 다운로드/일시정지/이어받기 불가)
        Disconnected,     // 네트워크 연결 끊김 (재접속 시 이어받기 가능)
        Error,            // 기타 전송 오류 (무결성 실패, 미등록 파일, 디스크 오류 등)
        FileMissing       // 완료 후 로컬 디스크에서 파일이 삭제/이동됨 (파일없음)
    }

    /// <summary>
    /// 송신자 파일 단위 대표 상태 (다수 수신자 중 최근 이벤트 및 현재 전송 현황을 종합)
    /// - 기본 상태: Ready(대기), Transferring(전송중), PausedBySender(송신자일시정지), CancelledBySender(송신취소), Expired(유효시간만료)
    /// - 수신자 임시 상태(5초간 표기 후 기본 상태로 자동 복귀): PausedByReceiver(수신자일시정지), CancelledByReceiver(수신자취소), CompletedByReceiver(수신자완료), DisconnectedByReceiver(수신자중지/연결끊김)
    /// </summary>
    public enum SenderFileStatus
    {
        Unregistered,            // 미등록
        Ready,                   // 대기 (전송대기)
        Transferring,            // 전송중 (1명 이상 전송 중)
        PausedBySender,          // 송신자일시정지
        CancelledBySender,       // 송신취소
        Expired,                 // 유효시간만료
        FileMissing,             // 파일없음 (원본 삭제)
        PausedByReceiver,        // 수신자일시정지 (5초간 표기 후 기본 상태로 복귀)
        CancelledByReceiver,     // 수신자취소 (5초간 표기 후 기본 상태로 복귀)
        CompletedByReceiver,     // 수신자완료 (5초간 표기 후 기본 상태로 복귀)
        DisconnectedByReceiver   // 수신자중지/연결끊김 (5초간 표기 후 기본 상태로 복귀)
    }

    /// <summary>
    /// GetSenderFileStatus(chId, msgId) 반환 정보
    /// </summary>
    public class SenderFileStatusInfo
    {
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public SenderFileStatus Status { get; set; }          // 현재 대표 상태 (5초 임시 수신자 이벤트 포함)
        public SenderFileStatus BaseStatus { get; set; }      // 5초 후 복귀할 기본 상태 (대기/전송중/송신자일시정지/송신취소/유효시간만료)
        public string StatusText { get; set; }                // 화면 표시용 한글 상태 문자열
        public bool IsTransientReceiverEvent { get; set; }    // 현재 수신자 이벤트 5초 임시 표기 중인지 여부
        public double TransientRemainingSeconds { get; set; } // 임시 표기 남은 초 (0 ~ 5초)
        public string LastEventPeerId { get; set; }           // 최근 이벤트 발생 수신자 사번
        public string LastEventPeerName { get; set; }         // 최근 이벤트 발생 수신자 이름
        public int ActiveTransferringCount { get; set; }      // 현재 전송 중인 수신자 수
        public int WaitingQueueCount { get; set; }            // 대기열 수신자 수
        public int PausedReceiverCount { get; set; }          // 일시정지 중인 수신자 수
        public int CompletedReceiverCount { get; set; }       // 전송 완료된 수신자 수
        public bool IsExpired { get; set; }
        public TimeSpan RemainingValidTime { get; set; }
        public string RemainingValidTimeText { get; set; }
    }

    /// <summary>
    /// 송신/수신 시 발생할 수 있는 상세 오류 코드
    /// </summary>
    public enum P2PErrorCode
    {
        None = 0,
        InvalidParameter,           // 잘못된 입력값 (빈 경로, 잘못된 포트/IP, 빈 msgID 등)
        SourceFileNotFound,         // RegisterFile 시 파일이 없거나 원본 파일이 삭제됨
        UnregisteredFileRequested,  // RegisterFile 하지 않은 chID/msgID를 수신자가 요청함
        FileExpired,                // 30분 유효시간이 만료된 파일을 요청함
        ServerBindError,            // 서버 포트 오픈 실패 (이미 사용 중인 포트 또는 잘못된 바인딩 IP)
        ConnectionFailed,           // 서버에 네트워크 접속 실패 (서버 미가동, IP/포트 오류, 타임아웃 등)
        NetworkDisconnected,        // 전송 도중 네트워크 연결 끊김
        IntegrityCheckFailed,       // 패킷 SHA-256 무결성 검증 실패
        DiskAccessError,            // 폴더 생성 실패, 파일 접근 권한/잠금 오류, 디스크 공간 부족
        ProtocolError               // 패킷 스타트 코드 불일치 또는 알 수 없는 명령
    }

    /// <summary>
    /// 오류 발생 시 전달되는 상세 오류 이벤트 인자
    /// </summary>
    public class P2PErrorEventArgs : EventArgs
    {
        public P2PErrorCode ErrorCode { get; set; }
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string PeerId { get; set; }
        public string PeerName { get; set; }
        public string ErrorMessage { get; set; }
        public Exception Exception { get; set; }
    }

    /// <summary>
    /// 기존에 받다가 중지된 파일(.part)의 사전 진행률 확인 결과 클래스
    /// </summary>
    public class PartialDownloadCheckResult
    {
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public string PartFilePath { get; set; }
        public string FinalFilePath { get; set; }
        public bool HasPartialFile { get; set; }
        public bool IsAlreadyCompleted { get; set; }
        public long SavedBytes { get; set; }
        public long TotalBytes { get; set; }
        public int SavedChunkCount { get; set; }
        public int TotalChunks { get; set; }
        public double SavedPercentage { get; set; }
        public string SummaryMessage { get; set; }
    }

    /// <summary>
    /// 송신자(서버)에 등록된 파일 정보 (chID + msgID 기준, 상태 및 30분 유효시간 확인 가능)
    /// </summary>
    [Serializable]
    public class RegisteredFileItem
    {
        public string ChId { get; set; }        // 채널ID (chID)
        public string MsgId { get; set; }       // 파일/메시지ID (msgID)
        public string FileKey => $"{ChId}_{MsgId}";
        public string FileName { get; set; }
        public string LocalSourcePath { get; set; }
        public long FileSize { get; set; }
        public int ChunkSize { get; set; }
        public int TotalChunks { get; set; }
        public long CreatedUtcTicks { get; set; }
        public long ExpireUtcTicks { get; set; }

        /// <summary>
        /// Watch 기능에 의해 파일 삭제가 이미 감지되어 알림이 발생했는지 여부
        /// </summary>
        public bool IsMissingNotified { get; set; }

        /// <summary>
        /// Watch 기능에 의해 유효시간 만료 알림이 이미 발생했는지 여부
        /// </summary>
        public bool IsExpiredNotified { get; set; }

        /// <summary>
        /// 송신자가 이 파일의 전송을 일시정지(PauseTransfer)해 둔 상태인지 여부
        /// </summary>
        public bool IsPausedBySender { get; set; }

        /// <summary>
        /// 송신자가 이 파일의 전송을 취소(CancelTransfer)한 상태인지 여부
        /// </summary>
        public bool IsCancelledBySender { get; set; }

        // 수신자 이벤트 5초 임시 표기 추적용 (GetSenderFileStatus 내부 동기화용)
        internal readonly object StatusLock = new object();
        internal SenderFileStatus? TransientStatus;
        internal DateTime TransientExpireUtc;
        internal string TransientPeerId;
        internal string TransientPeerName;
        internal long TransientSeq;

        public DateTime CreatedTimeUtc => new DateTime(CreatedUtcTicks, DateTimeKind.Utc);
        public DateTime ExpireTimeUtc => new DateTime(ExpireUtcTicks, DateTimeKind.Utc);

        /// <summary>
        /// 유효시간(30분) 만료 여부
        /// </summary>
        public bool IsExpired => DateTime.UtcNow > ExpireTimeUtc;

        /// <summary>
        /// 원본 파일 존재 여부
        /// </summary>
        public bool IsSourceFileExists => !string.IsNullOrEmpty(LocalSourcePath) && System.IO.File.Exists(LocalSourcePath);

        /// <summary>
        /// 현재 등록된 송신 파일의 상태 (Ready, PausedBySender, Cancelled, Expired, FileMissing)
        /// </summary>
        public TransferStatus Status
        {
            get
            {
                if (IsCancelledBySender) return TransferStatus.Cancelled;
                if (!IsSourceFileExists) return TransferStatus.FileMissing;
                if (IsExpired) return TransferStatus.Expired;
                if (IsPausedBySender) return TransferStatus.PausedBySender;
                return TransferStatus.Ready;
            }
        }

        /// <summary>
        /// 남은 유효시간 (TimeSpan)
        /// </summary>
        public TimeSpan RemainingValidTime
        {
            get
            {
                var rem = ExpireTimeUtc - DateTime.UtcNow;
                return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
            }
        }

        /// <summary>
        /// 남은 유효시간 표시 문자열 (예: "29:45 남음" 또는 "00:00 (유효시간 만료)")
        /// </summary>
        public string RemainingValidTimeText
        {
            get
            {
                if (IsExpired) return "00:00 (유효시간 만료)";
                var rem = RemainingValidTime;
                return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
            }
        }
    }

    /// <summary>
    /// 송신자(서버)에서 각 수신자별로 전송 중이거나 완료된 송신 상태 항목
    /// </summary>
    public class SenderTransferStatusItem
    {
        public string SessionKey { get; set; }
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public long FileSize { get; set; }
        public string PeerId { get; set; }
        public string PeerName { get; set; }
        public int CurrentChunkIndex { get; set; }
        public int TotalChunks { get; set; }
        public double ProgressPercentage => TotalChunks > 0 ? Math.Min(100.0, CurrentChunkIndex * 100.0 / TotalChunks) : 0.0;
        public TransferStatus Status { get; set; }
        public DateTime ExpireTimeUtc { get; set; }
        public bool IsExpired => DateTime.UtcNow > ExpireTimeUtc;

        public TimeSpan RemainingValidTime
        {
            get
            {
                var rem = ExpireTimeUtc - DateTime.UtcNow;
                return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
            }
        }

        public string RemainingValidTimeText
        {
            get
            {
                if (Status == TransferStatus.Completed) return "전송완료";
                if (Status == TransferStatus.Cancelled) return "취소됨";
                if (Status == TransferStatus.PausedBySender) return IsExpired ? "송신자 일시정지 (만료됨)" : "송신자 일시정지";
                if (IsExpired) return "00:00 (만료됨)";
                var rem = RemainingValidTime;
                return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
            }
        }
    }

    /// <summary>
    /// 수신자가 수신 시작 시 송신자에게 보내는 요청 헤더 정보 (사번, 이름, 채널ID, 파일ID)
    /// </summary>
    [Serializable]
    public class HandshakeRequest
    {
        public string PeerId { get; set; }      // 사번
        public string PeerName { get; set; }    // 이름
        public string ChId { get; set; }        // 채널ID (chID)
        public string MsgId { get; set; }       // 파일ID (msgID)
    }

    /// <summary>
    /// 송신자가 수신자에게 응답하는 파일 메타데이터 (유효시간 ExpireUtcTicks 포함)
    /// </summary>
    [Serializable]
    public class HandshakeResponse
    {
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public long FileSize { get; set; }
        public int ChunkSize { get; set; }
        public int TotalChunks { get; set; }
        public long CreatedUtcTicks { get; set; }
        public long ExpireUtcTicks { get; set; }
        public bool IsPausedBySender { get; set; }
    }

    /// <summary>
    /// 송신 또는 수신 등록된 파일이 로컬 디스크에서 삭제/이동되었을 때 Watch 기능이 발생시키는 이벤트 인자
    /// </summary>
    public class FileWatchEventArgs : EventArgs
    {
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public string MissingFilePath { get; set; }
        public string PeerId { get; set; }
        public string PeerName { get; set; }
        public TransferStatus Status { get; set; } // FileMissing 또는 Expired
        public string Message { get; set; }
    }

    /// <summary>
    /// 전송 진행률 및 상태 이벤트 인자
    /// </summary>
    public class TransferProgressEventArgs : EventArgs
    {
        public string SessionKey { get; set; }
        public string ChId { get; set; }
        public string MsgId { get; set; }
        public string FileName { get; set; }
        public string PeerId { get; set; }
        public string PeerName { get; set; }
        public int CurrentChunkIndex { get; set; }
        public int TotalChunks { get; set; }
        public int ChunkSize { get; set; }
        public long TransferredBytes { get; set; }
        public long TotalBytes { get; set; }
        public double ProgressPercentage => TotalBytes > 0 ? Math.Min(100.0, (double)TransferredBytes * 100.0 / TotalBytes) : 100.0;
        public TransferStatus Status { get; set; }
        public P2PErrorCode ErrorCode { get; set; }
        public DateTime ExpireTimeUtc { get; set; }
        public TimeSpan RemainingValidTime
        {
            get
            {
                if (ExpireTimeUtc == DateTime.MinValue) return TimeSpan.Zero;
                var rem = ExpireTimeUtc - DateTime.UtcNow;
                return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
            }
        }
        public string Message { get; set; }
        public string SavedFilePath { get; set; }

        /// <summary>
        /// 송신자 파일 대표 상태 (P2PSenderNode.OnProgress에서 자동 채워짐: 대기/전송중/송신자일시정지/송신취소/유효시간만료 및 5초 임시 수신자 상태)
        /// </summary>
        public SenderFileStatus SenderStatus { get; set; }

        /// <summary>
        /// 송신자 파일의 기본 상태 (5초 임시 수신자 상태 종료 후 복귀할 상태)
        /// </summary>
        public SenderFileStatus SenderBaseStatus { get; set; }

        /// <summary>
        /// 송신자 파일 대표 상태 한글 문자열 (예: "전송대기", "전송중 (2명)", "수신자완료 (홍길동)")
        /// </summary>
        public string SenderStatusText { get; set; }

        /// <summary>
        /// 해당 파일을 현재 전송 중인 수신자 수
        /// </summary>
        public int ActiveTransferringCount { get; set; }

        /// <summary>
        /// 수신자 이벤트 5초 임시 표기 종료 후 송신자 기본 상태(전송대기/전송중 등)로 자동 복귀하며 발생한 OnProgress인지 여부
        /// </summary>
        public bool IsSenderStatusRevertEvent { get; set; }
    }
}
