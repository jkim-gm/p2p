using System;

namespace P2PTransferLib
{
	// Command/packet type (2 bytes)
	public enum P2PCmd : ushort
	{
		KeyExchange = 0x0000,     // Bidirectional once at connect: ephemeral ECDH public key exchange (derives per-session AES-256 + HMAC keys)
		Handshake = 0x0001,       // Receiver -> Sender: sends peerId, peerName, chId, msgId (AES-256 encrypted)
		HandshakeAck = 0x0002,    // Sender -> Receiver: responds with registered file metadata (fileName, size, totalChunks, chunkSize, expiration; AES-256 encrypted)
		WaitQueue = 0x0003,       // Sender -> Receiver: notifies waiting-queue status due to concurrent transfer limit
		QueueReady = 0x0004,      // Sender -> Receiver: ready to request chunks
		RequestChunk = 0x0005,    // Receiver -> Sender: single request specifying StartChunkIndex
		Pause = 0x0006,           // Bidirectional: pause 
		Resume = 0x0007,          // Bidirectional: resume
		Cancel = 0x0008,          // Bidirectional: cancel
		FileCompleted = 0x0009,   // Receiver -> Sender: notifies all chunks received and file merged
		Error = 0x000A,           // Sender -> Receiver: error notification (unregistered chId/msgId, expired, missing file, etc.)
		QueryMetaOnly = 0x000B,   // Receiver -> Sender: queries file metadata only before download (for pre-checking partial resume percentage)
		DataChunk = 0x0020        // Sender -> Receiver: encrypted file chunk payload (64KB) + HMAC-128 auth tag
	}

	// Bit flags (1 Byte).
	[Flags]
	public enum P2PFrameFlags : byte
	{
		None = 0x00,
		Encrypted = 0x01,     // Payload encrypted with AES-256-CBC and authenticated with HMAC-SHA256-128
		Compressed = 0x02,    // Reserved bit for future compressed payload support
		SenderControl = 0x04  // Indicates sender-initiated control command (e.g., sender pause/resume)
	}

	// File transfer status.
	public enum TransferStatus
	{
		Ready,            // Send/receive file registered (waiting to start transfer)
		Connecting,       // Connecting via TCP and performing encrypted handshake with sender server
		WaitingQueue,     // Waiting in concurrent receiver limit queue
		Transferring,     // Transferring file chunks
		Paused,           // Paused by receiver (self)
		PausedBySender,   // Paused by sender
		Merging,          // Merging temporary file into final target
		Completed,        // Transfer completed
		Cancelled,        // Transfer cancelled
		Expired,          // Validity window (30 min) expired (new download/pause/resume blocked)
		Disconnected,     // Network disconnected (resumable on reconnect)
		Error,            // Other transfer error (integrity failure, unregistered file, disk error, etc.)
		FileMissing       // File deleted or moved from local disk after completion
	}

	// Aggregated per-file sender status across multiple receivers.
	// - Base states: Ready, Transferring, PausedBySender, CancelledBySender, Expired
	// - Transient receiver states (shown for 5s then auto-reverted to base state):
	//   PausedByReceiver, CancelledByReceiver, CompletedByReceiver, DisconnectedByReceiver
	public enum SenderFileStatus
	{
		Unregistered,            // Unregistered
		Ready,                   // Ready (waiting for receiver)
		Transferring,            // Transferring (1 or more active receivers)
		PausedBySender,          // Paused by sender
		CancelledBySender,       // Cancelled by sender
		Expired,                 // Validity expired
		FileMissing,             // Source file missing
		PausedByReceiver,        // Paused by receiver (shown for 5s, then reverts to base state)
		CancelledByReceiver,     // Cancelled by receiver (shown for 5s, then reverts to base state)
		CompletedByReceiver,     // Completed by receiver (shown for 5s, then reverts to base state)
		DisconnectedByReceiver   // Disconnected/stopped by receiver (shown for 5s, then reverts to base state)
	}

	// Return model for GetSenderFileStatus(chId, msgId).
	public class SenderFileStatusInfo
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public SenderFileStatus mStatus { get; set; }          // Current representative status (including 5s transient receiver event)
		public SenderFileStatus mBaseStatus { get; set; }      // Base status to revert to after 5s (Ready/Transferring/PausedBySender/CancelledBySender/Expired)
		public string mStatusText { get; set; }                // Display-ready status text
		public bool mIsTransientReceiverEvent { get; set; }    // Whether a 5s transient receiver event is currently displayed
		public double mTransientRemainingSeconds { get; set; } // Remaining seconds of transient display (0 to 5s)
		public string mLastEventPeerId { get; set; }           // Peer ID of the receiver that triggered the latest event
		public string mLastEventPeerName { get; set; }         // Peer name of the receiver that triggered the latest event
		public int mActiveTransferringCount { get; set; }      // Number of receivers currently transferring
		public int mWaitingQueueCount { get; set; }            // Number of receivers waiting in queue
		public int mPausedReceiverCount { get; set; }          // Number of paused receivers
		public int mCompletedReceiverCount { get; set; }       // Number of receivers that completed transfer
		public bool mIsExpired { get; set; }
		public TimeSpan mRemainingValidTime { get; set; }
		public string mRemainingValidTimeText { get; set; }
	}

	// Detailed error codes for send/receive operations.
	public enum P2PErrorCode
	{
		None = 0,
		InvalidParameter,           // Invalid parameter (empty path, invalid port/IP, empty msgID, etc.)
		SourceFileNotFound,         // Source file not found on RegisterFile or deleted later
		UnregisteredFileRequested,  // Receiver requested an unregistered chID/msgID
		FileExpired,                // Requested file exceeded its 30-minute validity window
		ServerBindError,            // Failed to bind/open server port (port in use or invalid bind IP)
		ConnectionFailed,           // Failed to connect to server (server stopped, wrong IP/port, timeout, etc.)
		NetworkDisconnected,        // Network disconnected during transfer
		IntegrityCheckFailed,       // Packet integrity verification failed
		DiskAccessError,            // Folder creation failed, file permission/lock error, or insufficient disk space
		ProtocolError               // Invalid packet start code or unknown protocol command
	}

	// Event arguments for detailed P2P errors.
	public class P2PErrorEventArgs : EventArgs
	{
		public P2PErrorCode mErrorCode { get; set; }
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mPeerId { get; set; }
		public string mPeerName { get; set; }
		public string mErrorMessage { get; set; }
		public Exception mException { get; set; }
	}

	// Result of pre-checking progress of an existing partial (.part) file.
	public class PartialDownloadCheckResult
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public string mPartFilePath { get; set; }
		public string mFinalFilePath { get; set; }
		public bool mHasPartialFile { get; set; }
		public bool mIsAlreadyCompleted { get; set; }
		public long mSavedBytes { get; set; }
		public long mTotalBytes { get; set; }
		public int mSavedChunkCount { get; set; }
		public int mTotalChunks { get; set; }
		public double mSavedPercentage { get; set; }
		public string mSummaryMessage { get; set; }
	}

	// Registered sender file metadata keyed by (chID + msgID), including status and 30-minute validity.
	[Serializable]
	public class RegisteredFileItem
	{
		public string mChId { get; set; }        // Channel ID (chID)
		public string mMsgId { get; set; }       // File/Message ID (msgID)
		public string mFileKey => $"{mChId}_{mMsgId}";
		public string mFileName { get; set; }
		public string mLocalSourcePath { get; set; }
		public long mFileSize { get; set; }
		public int mChunkSize { get; set; }
		public int mTotalChunks { get; set; }
		public long mCreatedUtcTicks { get; set; }
		public long mExpireUtcTicks { get; set; }

		// Whether file deletion has already been notified by the watcher.
		public bool mIsMissingNotified { get; set; }

		// Whether validity expiration has already been notified by the watcher.
		public bool mIsExpiredNotified { get; set; }

		// Whether the sender has paused transfers for this file via PauseTransfer.
		public bool mIsPausedBySender { get; set; }

		// Whether the sender has cancelled transfers for this file via CancelTransfer.
		public bool mIsCancelledBySender { get; set; }

		// Internal tracking for 5s transient receiver event status (used by GetSenderFileStatus)
		internal readonly object _statusLock = new object();
		internal SenderFileStatus? _transientStatus;
		internal DateTime _transientExpireUtc;
		internal string _transientPeerId;
		internal string _transientPeerName;
		internal long _transientSeq;

		public DateTime mCreatedTimeUtc => new DateTime(mCreatedUtcTicks, DateTimeKind.Utc);
		public DateTime mExpireTimeUtc => new DateTime(mExpireUtcTicks, DateTimeKind.Utc);

		// Whether the validity window (30 minutes) has expired.
		public bool mIsExpired => DateTime.UtcNow > mExpireTimeUtc;

		// Whether the source file exists on disk.
		public bool mIsSourceFileExists => !string.IsNullOrEmpty(mLocalSourcePath) && System.IO.File.Exists(mLocalSourcePath);

		// Current status of the registered sender file (Ready, PausedBySender, Cancelled, Expired, FileMissing).
		public TransferStatus mStatus
		{
			get
			{
				if (mIsCancelledBySender) return TransferStatus.Cancelled;
				if (!mIsSourceFileExists) return TransferStatus.FileMissing;
				if (mIsExpired) return TransferStatus.Expired;
				if (mIsPausedBySender) return TransferStatus.PausedBySender;
				return TransferStatus.Ready;
			}
		}

		// Remaining validity time (TimeSpan).
		public TimeSpan mRemainingValidTime
		{
			get
			{
				var rem = mExpireTimeUtc - DateTime.UtcNow;
				return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
			}
		}

		// Formatted remaining validity time string.
		public string mRemainingValidTimeText
		{
			get
			{
				if (mIsExpired) return "00:00 (유효시간 만료)";
				var rem = mRemainingValidTime;
				return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
			}
		}
	}

	// Per-receiver transfer status entry tracked on the sender (server).
	public class SenderTransferStatusItem
	{
		public string mSessionKey { get; set; }
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public long mFileSize { get; set; }
		public string mPeerId { get; set; }
		public string mPeerName { get; set; }
		public int mCurrentChunkIndex { get; set; }
		public int mTotalChunks { get; set; }
		public double mProgressPercentage => mTotalChunks > 0 ? Math.Min(100.0, mCurrentChunkIndex * 100.0 / mTotalChunks) : 0.0;
		public TransferStatus mStatus { get; set; }
		public DateTime mExpireTimeUtc { get; set; }
		public bool mIsExpired => DateTime.UtcNow > mExpireTimeUtc;

		public TimeSpan mRemainingValidTime
		{
			get
			{
				var rem = mExpireTimeUtc - DateTime.UtcNow;
				return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
			}
		}

		public string mRemainingValidTimeText
		{
			get
			{
				if (mStatus == TransferStatus.Completed) return "전송완료";
				if (mStatus == TransferStatus.Cancelled) return "취소됨";
				if (mStatus == TransferStatus.PausedBySender) return mIsExpired ? "송신자 일시정지 (만료됨)" : "송신자 일시정지";
				if (mIsExpired) return "00:00 (만료됨)";
				var rem = mRemainingValidTime;
				return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
			}
		}
	}

	// Initial handshake request payload sent from receiver to sender (peerId, peerName, chId, msgId).
	[Serializable]
	public class HandshakeRequest
	{
		public string mPeerId { get; set; }      // Peer ID (employee/user ID)
		public string mPeerName { get; set; }    // Peer display name
		public string mChId { get; set; }        // Channel ID (chID)
		public string mMsgId { get; set; }       // File ID (msgID)
	}

	// File metadata response sent from sender to receiver (includes ExpireUtcTicks).
	[Serializable]
	public class HandshakeResponse
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public long mFileSize { get; set; }
		public int mChunkSize { get; set; }
		public int mTotalChunks { get; set; }
		public long mCreatedUtcTicks { get; set; }
		public long mExpireUtcTicks { get; set; }
		public bool mIsPausedBySender { get; set; }
	}

	// Event arguments raised by the file watcher when a watched file is deleted, moved, or restored.
	public class FileWatchEventArgs : EventArgs
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public string mMissingFilePath { get; set; }
		public string mPeerId { get; set; }
		public string mPeerName { get; set; }
		public TransferStatus mStatus { get; set; } // FileMissing or Expired
		public string mMessage { get; set; }
	}

	// Event arguments for transfer progress and status updates.
	public class TransferProgressEventArgs : EventArgs
	{
		public string mSessionKey { get; set; }
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public string mPeerId { get; set; }
		public string mPeerName { get; set; }
		public int mCurrentChunkIndex { get; set; }
		public int mTotalChunks { get; set; }
		public int mChunkSize { get; set; }
		public long mTransferredBytes { get; set; }
		public long mTotalBytes { get; set; }
		public double mProgressPercentage => mTotalBytes > 0 ? Math.Min(100.0, (double)mTransferredBytes * 100.0 / mTotalBytes) : 100.0;
		public TransferStatus mStatus { get; set; }
		public P2PErrorCode mErrorCode { get; set; }
		public DateTime mExpireTimeUtc { get; set; }
		public TimeSpan mRemainingValidTime
		{
			get
			{
				if (mExpireTimeUtc == DateTime.MinValue) return TimeSpan.Zero;
				var rem = mExpireTimeUtc - DateTime.UtcNow;
				return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
			}
		}
		public string mMessage { get; set; }
		public string mSavedFilePath { get; set; }

		// Representative sender file status
		public SenderFileStatus mSenderStatus { get; set; }

		// Underlying base sender status
		public SenderFileStatus mSenderBaseStatus { get; set; }

		// Display-ready sender representative status text.
		public string mSenderStatusText { get; set; }

		// Number of receivers currently transferring this file.
		public int mActiveTransferringCount { get; set; }

		// Whether this OnProgress event was triggered by automatic reversion to base status
		public bool mIsSenderStatusRevertEvent { get; set; }
	}
}
