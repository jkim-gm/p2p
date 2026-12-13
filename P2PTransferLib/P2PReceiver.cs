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
	public class P2PReceiverItem
	{
		public string mTaskKey { get; set; }
		public string mServerIp { get; set; }
		public int mServerPort { get; set; }
		public string mPeerId { get; set; }      // Peer ID (employee/user ID)
		public string mPeerName { get; set; }    // Peer display name
		public string mChId { get; set; }        // Channel ID (chID)
		public string mMsgId { get; set; }       // File ID (msgID)
		public string mFileName { get; set; }
		public string mDownloadFolder { get; set; }
		public long mFileSize { get; set; }
		public int mCurrentChunkIndex { get; set; }
		public int mTotalChunks { get; set; }
		public double mProgressPercentage => mTotalChunks > 0 ? Math.Min(100.0, mCurrentChunkIndex * 100.0 / mTotalChunks) : 0.0;
		public TransferStatus mStatus { get; set; }
		public bool mIsConnected { get; internal set; }
		public P2PErrorCode mLastErrorCode { get; set; }
		public string mLastErrorMessage { get; set; }
		public string mSavedFilePath { get; set; }
		public string mPartFilePath { get; set; }
		public DateTime mStartedTime { get; set; }
		public DateTime mExpireTimeUtc { get; set; }
		public bool mIsMissingNotified { get; set; }
		public bool mIsExpiredNotified { get; set; }

		public bool mIsExpired => mExpireTimeUtc != DateTime.MinValue && DateTime.UtcNow > mExpireTimeUtc;
		
		// Remaining time
		public TimeSpan mRemainingValidTime
		{
			get
			{
				if (mExpireTimeUtc == DateTime.MinValue) return TimeSpan.Zero;
				var rem = mExpireTimeUtc - DateTime.UtcNow;
				return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
			}
		}

		// Formatted string for remaining time.
		public string mRemainingValidTimeText
		{
			get
			{
				if (mStatus == TransferStatus.Completed) return "전송완료";
				if (mStatus == TransferStatus.FileMissing) return "파일없음";
				if (mStatus == TransferStatus.Cancelled) return "취소됨";
				if (mStatus == TransferStatus.Connecting) return "서버 연결 중...";
				if (mStatus == TransferStatus.PausedBySender) return mIsExpired ? "송신자 일시정지 (만료됨)" : "송신자 일시정지";
				if (mStatus == TransferStatus.Disconnected) return mIsExpired ? "연결 끊김 (만료됨)" : "연결 끊김 (이어받기 가능)";
				if (mExpireTimeUtc == DateTime.MinValue) return "확인중";
				if (mIsExpired) return "00:00 (만료됨)";
				var rem = mRemainingValidTime;
				return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
			}
		}

		internal TcpClient _client { get; set; }
		internal NetworkStream _stream { get; set; }
		internal P2PCryptoSession _crypto { get; set; }
		internal SemaphoreSlim _writeLock { get; } = new SemaphoreSlim(1, 1);
		internal CancellationTokenSource _cts { get; set; }
		internal long _lastProgressTick { get; set; }
		internal bool _isPaused { get; set; }          // Paused by receiver (self)
		internal bool _isPausedBySender { get; set; }  // Paused by sender
		internal bool _isCancelled { get; set; }
		internal bool _isTerminatedByControl { get; set; }

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
		public void RefreshStatus()
		{
			if (mStatus == TransferStatus.Completed && !string.IsNullOrEmpty(mSavedFilePath))
			{
				if (!File.Exists(mSavedFilePath))
				{
					mStatus = TransferStatus.FileMissing;
				}
			}

			if (mStatus != TransferStatus.Completed && mStatus != TransferStatus.FileMissing &&
				mStatus != TransferStatus.Cancelled && mStatus != TransferStatus.Connecting &&
				mStatus != TransferStatus.Transferring && mStatus != TransferStatus.Merging && mIsExpired)
			{
				mStatus = TransferStatus.Expired;
			}
		}
	}

	// P2P Receiver client	
	public class P2PReceiver : IDisposable
	{
		public static P2PReceiver Instance { get; } = new P2PReceiver();
		private bool _enableLog = false;

		// OnProgress events/logs interval during Transferring (default: 500ms).
		private double _progressIntervalMs { get; set; } = 500.0;

		// Default validity duration (default: 30 minutes).
		private TimeSpan _validDuration { get; set; } = TimeSpan.FromMinutes(30);

		// Server connection timeout (default: 5000ms).
		private int _connectTimeoutMs { get; set; } = 5000;

		// Thread-safe collection managing multiple receive tasks (Key: "{chId}_{msgId}")
		private readonly ConcurrentDictionary<string, P2PReceiverItem> _receiverMap = new ConcurrentDictionary<string, P2PReceiverItem>();
		private readonly object _fileNameResolveLock = new object();

		// Log output event
		public event Action<string> OnLog;
		// Progress and status event
		public event EventHandler<TransferProgressEventArgs> OnProgress;
		// Detailed error event
		public event EventHandler<P2PErrorEventArgs> OnError;

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private static string _normalizePath(string path)
		{
			if (string.IsNullOrWhiteSpace(path)) return string.Empty;
			try
			{
				return Path.GetFullPath(path.Trim().Trim('"'));
			}
			catch
			{
				return path.Trim().Trim('"');
			}
		}

		private bool _validateConnectionParameters(string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder, out string errorMsg)
		{
			errorMsg = null;

			if (string.IsNullOrWhiteSpace(msgId))
			{
				errorMsg = "Requested file ID (msgID) is empty. Please provide a valid msgID.";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
				return false;
			}

			if (serverPort <= 0 || serverPort > 65535)
			{
				errorMsg = $"Invalid server port ({serverPort}). Port must be between 1 and 65535.";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
				return false;
			}

			string trimmedIp = (serverIp ?? "").Trim();
			if (!trimmedIp.Equals("localhost", StringComparison.OrdinalIgnoreCase) && !IPAddress.TryParse(trimmedIp, out _))
			{
				errorMsg = $"Invalid server IP address format ('{serverIp}'). Provide a valid IP address (e.g., 127.0.0.1).";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
				return false;
			}

			if (!string.IsNullOrWhiteSpace(downloadFolder) && downloadFolder.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
			{
				errorMsg = $"Download folder path contains invalid characters: '{downloadFolder}'";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
				return false;
			}

			return true;
		}

		private static void _splitDirectoryAndFileName(string savePathOrFolder, string serverFileName, out string targetDir, out string fileName)
		{
			string cleanPath = _normalizePath(savePathOrFolder);
			if (string.IsNullOrWhiteSpace(cleanPath))
			{
				targetDir = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");
				fileName = serverFileName;
				return;
			}

			string lastSegment = Path.GetFileName(cleanPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
			bool looksLikeFilePath =
				(!string.IsNullOrEmpty(serverFileName) && string.Equals(lastSegment, serverFileName, StringComparison.OrdinalIgnoreCase)) ||
				File.Exists(cleanPath) ||
				File.Exists(cleanPath + ".part") ||
				(!string.IsNullOrEmpty(Path.GetExtension(lastSegment)));

			if (looksLikeFilePath)
			{
				string parentDir = Path.GetDirectoryName(cleanPath);
				targetDir = string.IsNullOrWhiteSpace(parentDir)
					? Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads")
					: parentDir;
				fileName = !string.IsNullOrWhiteSpace(lastSegment) ? lastSegment : serverFileName;
			}
			else
			{
				targetDir = cleanPath;
				fileName = serverFileName;
			}
		}

		// Appends " (1)", " (2)", etc. if a file with the same name already exists.
		private string _resolveTargetFileName(string downloadFolder, string originalFileName, string currentTaskKey)
		{
			lock (_fileNameResolveLock)
			{
				string baseName = Path.GetFileNameWithoutExtension(originalFileName);
				string ext = Path.GetExtension(originalFileName);

				int index = 0;
				while (true)
				{
					string candidateName = index == 0 ? originalFileName : $"{baseName} ({index}){ext}";
					string candidateFinalPath = Path.Combine(downloadFolder, candidateName);
					string candidatePartPath = candidateFinalPath + ".part";

					// Check whether another active receive task is currently using this file name (or .part)
					bool usedByOtherActiveTask = _receiverMap.Values.Any(x =>
						x.mTaskKey != currentTaskKey &&
						(x.mStatus == TransferStatus.WaitingQueue || x.mStatus == TransferStatus.Transferring || x.mStatus == TransferStatus.Paused || x.mStatus == TransferStatus.Merging) &&
						string.Equals(x.mSavedFilePath, candidateFinalPath, StringComparison.OrdinalIgnoreCase));

					if (usedByOtherActiveTask)
					{
						index++;
						continue;
					}

					// 1) If an interrupted .part file exists, select this name to resume
					if (File.Exists(candidatePartPath))
					{
						return candidateName;
					}

					// 2) If a completed file already exists, try next suffix (1), (2)... without overwriting
					if (File.Exists(candidateFinalPath))
					{
						index++;
						continue;
					}

					// 3) Confirmed available, conflict-free file name
					return candidateName;
				}
			}
		}

		private string _getUniqueAvailableFileName(string downloadFolder, string originalFileName)
		{
			lock (_fileNameResolveLock)
			{
				string baseName = Path.GetFileNameWithoutExtension(originalFileName);
				string ext = Path.GetExtension(originalFileName);

				int index = 0;
				while (true)
				{
					string candidateName = index == 0 ? originalFileName : $"{baseName} ({index}){ext}";
					string candidateFinalPath = Path.Combine(downloadFolder, candidateName);
					if (!File.Exists(candidateFinalPath))
					{
						return candidateName;
					}
					index++;
				}
			}
		}

		// Calculate received chunk size from the current ".part" file length by chunkSize (64KB)
		private int _getSavedChunkIndexFromPartFile(string partPath, int chunkSize, long totalFileSize, int totalChunks)
		{
			try
			{
				if (string.IsNullOrEmpty(partPath) || !File.Exists(partPath) || chunkSize <= 0)
					return 0;

				long len = new FileInfo(partPath).Length;
				if (len <= 0) return 0;

				if (totalFileSize > 0 && len >= totalFileSize && totalChunks > 0)
				{
					return totalChunks;
				}

				int completedChunks = (int)(len / chunkSize);
				if (totalChunks > 0 && completedChunks > totalChunks)
				{
					return 0;
				}
				return Math.Max(0, completedChunks);
			}
			catch
			{
				return 0;
			}
		}

		private void _cleanupTempPartFile(string partPath)
		{
			try { if (!string.IsNullOrEmpty(partPath) && File.Exists(partPath)) File.Delete(partPath); } catch { }
		}

		private static bool _isSocketDisconnected(TcpClient client)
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

		private async Task _connectWithTimeoutAsync(TcpClient client, string host, int port, int timeoutMs)
		{
			var connectTask = client.ConnectAsync(host, port);
			var delayTask = Task.Delay(timeoutMs);
			var completed = await Task.WhenAny(connectTask, delayTask).ConfigureAwait(false);
			if (completed != connectTask)
			{
				try { client.Close(); } catch { }
				throw new TimeoutException($"Connection to server ({host}:{port}) timed out after {timeoutMs / 1000.0:0.#}s. Check server status and IP/port.");
			}
			await connectTask.ConfigureAwait(false); // Propagate any SocketException thrown during connect
		}

		private async Task _sendControlAsync(P2PReceiverItem item, P2PCmd cmd, int chunkIndex)
		{
			var stream = item._stream;
			var crypto = item._crypto;
			if (stream == null || crypto == null) return;

			await item._writeLock.WaitAsync().ConfigureAwait(false);
			try
			{
				await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, cmd, chunkIndex, null, CancellationToken.None).ConfigureAwait(false);
			}
			catch { }
			finally
			{
				item._writeLock.Release();
			}
		}

		private void _parseServerErrorAndNotify(string rawServerError, string chId, string msgId, string peerId, string peerName, out P2PErrorCode errorCode, out string userFriendlyMessage)
		{
			if (string.IsNullOrEmpty(rawServerError))
			{
				errorCode = P2PErrorCode.ProtocolError;
				userFriendlyMessage = "Server returned an unknown error.";
			}
			else if (rawServerError.StartsWith("UNREGISTERED:"))
			{
				errorCode = P2PErrorCode.UnregisteredFileRequested;
				userFriendlyMessage = rawServerError.Substring("UNREGISTERED:".Length);
			}
			else if (rawServerError.StartsWith("EXPIRED:"))
			{
				errorCode = P2PErrorCode.FileExpired;
				userFriendlyMessage = rawServerError.Substring("EXPIRED:".Length);
			}
			else if (rawServerError.StartsWith("FILE_MISSING:"))
			{
				errorCode = P2PErrorCode.SourceFileNotFound;
				userFriendlyMessage = rawServerError.Substring("FILE_MISSING:".Length);
			}
			else if (rawServerError.StartsWith("SERVER_STOPPED:"))
			{
				errorCode = P2PErrorCode.NetworkDisconnected;
				userFriendlyMessage = rawServerError.Substring("SERVER_STOPPED:".Length);
			}
			else
			{
				errorCode = P2PErrorCode.ProtocolError;
				userFriendlyMessage = rawServerError;
			}

			_raiseError(errorCode, chId, msgId, peerId, peerName, userFriendlyMessage);
		}

		private async Task<P2PReceiverItem> _startRegisteredItemAsync(P2PReceiverItem item)
		{
			item.RefreshStatus();

			// Ignore duplicate start
			if (item.mStatus == TransferStatus.Connecting || item.mStatus == TransferStatus.WaitingQueue || item.mStatus == TransferStatus.Transferring || item.mStatus == TransferStatus.Merging)
			{
				_log($"[Duplicate Start Ignored] Item (chID:'{item.mChId}', msgID:'{item.mMsgId}') is already in progress ({item.mProgressPercentage:0.0}%).");
				return item;
			}

			// Expired: block new download or resume
			if (item.mStatus == TransferStatus.Expired || item.mIsExpired)
			{
				item.mIsConnected = false;
				item.mStatus = TransferStatus.Expired;
				string expMsg = $"Cannot download or resume expired file (chID:'{item.mChId}', msgID:'{item.mMsgId}').";
				item.mLastErrorCode = P2PErrorCode.FileExpired;
				item.mLastErrorMessage = expMsg;
				_raiseError(P2PErrorCode.FileExpired, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, expMsg);
				_raiseProgress(item, 64 * 1024, TransferStatus.Expired, expMsg, null, P2PErrorCode.FileExpired);
				return item;
			}

			// Paused by sender: receiver cannot unilaterally resume
			if (item._isPausedBySender || item.mStatus == TransferStatus.PausedBySender)
			{
				_log($"[Waiting Resume] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' is paused by sender. Waiting for sender to resume.");
				return item;
			}

			// Paused by receiver and Start called again: resume directly
			if (item._isPaused || item.mStatus == TransferStatus.Paused)
			{
				if (item._stream != null && item._client != null && item._client.Connected && !_isSocketDisconnected(item._client))
				{
					item.mIsConnected = true;
					item._isPaused = false;
					item.mStatus = TransferStatus.Transferring;
					_ = _sendControlAsync(item, P2PCmd.Resume, item.mCurrentChunkIndex);
					_log($"[Receive Resumed] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' resumed from {item.mProgressPercentage:0.0}% ({item.mCurrentChunkIndex}/{item.mTotalChunks} chunks).");
					_raiseProgress(item, 64 * 1024, TransferStatus.Transferring, "전송 재개됨", null);
					return item;
				}
			}

			// Re-downloading after Completed/Cancelled: clear previous paths
			if (item.mStatus == TransferStatus.Completed || item.mStatus == TransferStatus.Cancelled)
			{
				item.mPartFilePath = null;
				item.mSavedFilePath = null;
				item.mCurrentChunkIndex = 0;
			}

			// Clean up previous session and start a new background download session
			try { item._cts?.Cancel(); } catch { }
			try { item._client?.Close(); } catch { }

			item.mIsConnected = false;
			item._isCancelled = false;
			item._isPaused = false;
			item._isPausedBySender = false;
			item._isTerminatedByControl = false;
			item.mLastErrorCode = P2PErrorCode.None;
			item.mLastErrorMessage = null;
			item.mStatus = TransferStatus.Connecting;
			item._cts = new CancellationTokenSource();

			_log($"[Download Start] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' -> server({item.mServerIp}:{item.mServerPort})");
			_raiseProgress(item, 64 * 1024, TransferStatus.Connecting, "Connecting to server...", null);

			// Await TCP connect and handshake (file transfer in background)
			var connectTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
			_ = Task.Run(() => _runDownloadSessionAsync(item, item.mDownloadFolder, connectTcs));
			await connectTcs.Task.ConfigureAwait(false);
			return item;
		}

		private async Task _runDownloadSessionAsync(P2PReceiverItem item, string savePathOrFolder, TaskCompletionSource<bool> connectTcs)
		{
			CancellationToken ct = item._cts.Token;
			string partFilePath = null;
			int chunkSize = 64 * 1024;

			using (var client = new TcpClient())
			{
				item._client = client;
				client.NoDelay = true;
				try
				{
					_log($"[Connecting] ({item.mServerIp}:{item.mServerPort})... (peerId:{item.mPeerId}, peerName:{item.mPeerName}, chID:{item.mChId}, msgID:{item.mMsgId})");

					try
					{
						await _connectWithTimeoutAsync(client, item.mServerIp, item.mServerPort, _connectTimeoutMs).ConfigureAwait(false);
					}
					catch (Exception connEx)
					{
						string connErrMsg = $"Unable to connect ({item.mServerIp}:{item.mServerPort}). ({connEx.Message})";
						item.mStatus = TransferStatus.Error;
						item.mLastErrorCode = P2PErrorCode.ConnectionFailed;
						item.mLastErrorMessage = connErrMsg;
						_raiseError(P2PErrorCode.ConnectionFailed, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, connErrMsg, connEx);
						_raiseProgress(item, chunkSize, TransferStatus.Error, connErrMsg, null, P2PErrorCode.ConnectionFailed);
						return;
					}

					NetworkStream stream = client.GetStream();
					item._stream = stream;

					// ECDH key exchange: 64KB chunks use AES-256 + HMAC-128
					using (var crypto = await P2PCryptoSession.CreateAsClientAsync(stream, ct).ConfigureAwait(false))
					{
						item._crypto = crypto;

						// Send Handshake: peerId, peerName, chId, msgId (AES-256 encrypted)
						var hsReq = new HandshakeRequest
						{
							mPeerId = item.mPeerId,
							mPeerName = item.mPeerName,
							mChId = item.mChId,
							mMsgId = item.mMsgId
						};
						await item._writeLock.WaitAsync(ct).ConfigureAwait(false);
						try
						{
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Handshake, 0, FrameStreamHelper.SerializeJson(hsReq), ct).ConfigureAwait(false);
						}
						finally
						{
							item._writeLock.Release();
						}

						// Receive file metadata (HandshakeAck) or Error/Cancel from server (auto-decrypted + HMAC verified)
						P2PFrame ackFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
						if (ackFrame == null)
							throw new IOException("Connection closed.");

						if (ackFrame.mCommand == P2PCmd.Cancel)
						{
							string cancelText = string.IsNullOrWhiteSpace(ackFrame.GetPayloadText())
								? "Cancelled by the sender."
								: ackFrame.GetPayloadText();
							item._isCancelled = true;
							item.mStatus = TransferStatus.Cancelled;
							item.mLastErrorMessage = cancelText;
							_log($"[Cancelled By Sender] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' - {cancelText}");
							_raiseProgress(item, chunkSize, TransferStatus.Cancelled, cancelText, null);
							return;
						}

						if (ackFrame.mCommand == P2PCmd.Error)
						{
							_parseServerErrorAndNotify(ackFrame.GetPayloadText(), item.mChId, item.mMsgId, item.mPeerId, item.mPeerName,
								out P2PErrorCode errCode, out string friendlyErrMsg);

							item.mLastErrorCode = errCode;
							item.mLastErrorMessage = friendlyErrMsg;
							item.mStatus = errCode == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error;
							if (errCode == P2PErrorCode.FileExpired) item.mExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);

							_raiseProgress(item, chunkSize, item.mStatus, friendlyErrMsg, null, errCode);
							return;
						}

						if (ackFrame.mCommand != P2PCmd.HandshakeAck)
						{
							string protoErr = $"Unexpected response ({ackFrame.mCommand}).";
							item.mStatus = TransferStatus.Error;
							item.mLastErrorCode = P2PErrorCode.ProtocolError;
							item.mLastErrorMessage = protoErr;
							_raiseError(P2PErrorCode.ProtocolError, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, protoErr);
							_raiseProgress(item, chunkSize, TransferStatus.Error, protoErr, null, P2PErrorCode.ProtocolError);
							return;
						}

						var fileMeta = FrameStreamHelper.DeserializeJson<HandshakeResponse>(ackFrame.GetPayloadText());
						if (fileMeta == null) return;

						item.mFileSize = fileMeta.mFileSize;
						item.mTotalChunks = fileMeta.mTotalChunks;
						if (fileMeta.mExpireUtcTicks > 0)
						{
							item.mExpireTimeUtc = new DateTime(fileMeta.mExpireUtcTicks, DateTimeKind.Utc);
						}
						if (fileMeta.mIsPausedBySender)
						{
							item._isPausedBySender = true;
							item.mStatus = TransferStatus.PausedBySender;
						}
						chunkSize = fileMeta.mChunkSize > 0 ? fileMeta.mChunkSize : 64 * 1024;

						_splitDirectoryAndFileName(savePathOrFolder, fileMeta.mFileName, out string targetDir, out string desiredFileName);

						try
						{
							if (!Directory.Exists(targetDir))
							{
								Directory.CreateDirectory(targetDir);
							}
						}
						catch (Exception dirEx)
						{
							string errMsg = $"Cannot access target folder ('{targetDir}'): {dirEx.Message}";
							item.mStatus = TransferStatus.Error;
							item.mLastErrorCode = P2PErrorCode.DiskAccessError;
							item.mLastErrorMessage = errMsg;
							_raiseError(P2PErrorCode.DiskAccessError, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, errMsg, dirEx);
							_raiseProgress(item, chunkSize, TransferStatus.Error, errMsg, null, P2PErrorCode.DiskAccessError);
							return;
						}

						string accidentalDirPath = Path.Combine(targetDir, desiredFileName);
						if (Directory.Exists(accidentalDirPath))
						{
							try { Directory.Delete(accidentalDirPath, true); } catch { }
						}

						string targetFileName;
						if (!string.IsNullOrEmpty(item.mPartFilePath) && File.Exists(item.mPartFilePath) && !string.IsNullOrEmpty(item.mFileName))
						{
							targetFileName = item.mFileName;
						}
						else
						{
							targetFileName = _resolveTargetFileName(targetDir, desiredFileName, item.mTaskKey);
						}

						item.mFileName = targetFileName;
						item.mDownloadFolder = targetDir;

						string finalFilePath = Path.Combine(targetDir, targetFileName);
						partFilePath = finalFilePath + ".part";
						item.mPartFilePath = partFilePath;
						item.mSavedFilePath = finalFilePath;
						item.mIsMissingNotified = false;

						var partialInfo = CheckPartialFileProgress(targetDir, targetFileName, item.mFileSize, chunkSize);
						int startChunk = partialInfo.mHasPartialFile ? partialInfo.mSavedChunkCount : 0;
						item.mCurrentChunkIndex = startChunk;

						if (partialInfo.mHasPartialFile && startChunk > 0)
						{
							_log($"[Resume Detected] '{targetFileName}' ({partialInfo.mSavedPercentage:0.0}%, {startChunk}/{item.mTotalChunks} #{startChunk + 1})");
						}
						else
						{
							string renameNote = !string.Equals(targetFileName, desiredFileName, StringComparison.OrdinalIgnoreCase)
								? $" (renamed : '{desiredFileName}' -> '{targetFileName}')"
								: "";
							_log($"[Confirmed chID:'{item.mChId}', msgID:'{item.mMsgId}' -> path:'{finalFilePath}'{renameNote}, size:{P2PSenderNode.FormatBytes(item.mFileSize)}, chunks:{item.mTotalChunks}, ttl:{(int)item.mRemainingValidTime.TotalMinutes:D2}:{item.mRemainingValidTime.Seconds:D2}");
						}

						// TCP connect + ECDH key exchange + HandshakeAck verified: notify await StartDownloadAsync() caller of success
						item.mIsConnected = true;
						if (!fileMeta.mIsPausedBySender)
						{
							item.mStatus = TransferStatus.WaitingQueue;
						}
						connectTcs?.TrySetResult(true);

						// Wait for WaitQueue, PausedBySender, or QueueReady from server
						while (true)
						{
							P2PFrame qFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
							if (qFrame == null)
								throw new IOException("Disconnected while waiting in queue.");

							if (qFrame.mCommand == P2PCmd.WaitQueue)
							{
								item.mStatus = TransferStatus.WaitingQueue;
								_log($"[Waiting Queue] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName}).");
								_raiseProgress(item, chunkSize, TransferStatus.WaitingQueue, "Waiting in queue", null);
								continue;
							}
							else if (qFrame.mCommand == P2PCmd.QueueReady)
							{
								item.mStatus = item._isPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Transferring;
								_log($"[Receive] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName}) : {item.mProgressPercentage:0.0}%).");
								_raiseProgress(item, chunkSize, item.mStatus, item._isPausedBySender ? "Paused by sender" : $"Started ({startChunk}/{item.mTotalChunks})", null);
								break;
							}
							else if (qFrame.mCommand == P2PCmd.Pause)
							{
								item._isPausedBySender = true;
								item.mStatus = TransferStatus.PausedBySender;
								_log($"[Paused] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName})");
								_raiseProgress(item, chunkSize, TransferStatus.PausedBySender, "Paused by sender", null);
								continue;
							}
							else if (qFrame.mCommand == P2PCmd.Resume)
							{
								item._isPausedBySender = false;
								item.mStatus = TransferStatus.WaitingQueue;
								_log($"[Resumed] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName})");
								_raiseProgress(item, chunkSize, TransferStatus.WaitingQueue, "Resumed by sender", null);
								continue;
							}
							else if (qFrame.mCommand == P2PCmd.Cancel)
							{
								item._isCancelled = true;
								throw new OperationCanceledException("Cancelled by sender server.");
							}
							else if (qFrame.mCommand == P2PCmd.Error)
							{
								_parseServerErrorAndNotify(qFrame.GetPayloadText(), item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, out P2PErrorCode ec, out string em);
								item.mLastErrorCode = ec;
								item.mLastErrorMessage = em;
								item.mStatus = ec == P2PErrorCode.NetworkDisconnected
									? TransferStatus.Disconnected
									: (ec == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error);
								if (ec == P2PErrorCode.FileExpired) item.mExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);
								_raiseProgress(item, chunkSize, item.mStatus, em, null, ec);
								return;
							}
						}

						// Request starting chunk index once, then continuously receive streamed chunks
						client.ReceiveBufferSize = 256 * 1024;
						if (startChunk < item.mTotalChunks)
						{
							await _sendControlAsync(item, P2PCmd.RequestChunk, startChunk).ConfigureAwait(false);
						}

						using (var partFs = new FileStream(partFilePath, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite, 64 * 1024, useAsync: true))
						{
							long resumeOffset = Math.Min(item.mFileSize, (long)startChunk * chunkSize);
							partFs.SetLength(resumeOffset);
							partFs.Seek(resumeOffset, SeekOrigin.Begin);

							for (int chunkIdx = startChunk; chunkIdx < item.mTotalChunks; chunkIdx++)
							{
								ct.ThrowIfCancellationRequested();
								if (item._isCancelled)
									throw new OperationCanceledException();

								// Continuously receive data chunks and control commands
								P2PFrame dataFrame = null;
								while (true)
								{
									dataFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
									if (dataFrame == null)
										throw new IOException("Network lost.");

									if (dataFrame.mCommand == P2PCmd.DataChunk)
									{
										break;
									}
									else if (dataFrame.mCommand == P2PCmd.Pause)
									{
										item._isPausedBySender = true;
										item.mStatus = TransferStatus.PausedBySender;
										await partFs.FlushAsync(ct).ConfigureAwait(false);
										_log($"[Paused By Sender] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName}) - (chunk {item.mCurrentChunkIndex}/{item.mTotalChunks}, {item.mProgressPercentage:0.0}%)");
										_raiseProgress(item, chunkSize, TransferStatus.PausedBySender, "Paused By Sender", null);
										continue;
									}
									else if (dataFrame.mCommand == P2PCmd.Resume)
									{
										item._isPausedBySender = false;
										TransferStatus nextStatus = item._isPaused ? TransferStatus.Paused : TransferStatus.Transferring;
										string nextMsg = item._isPaused ? "Resumed by sender (receiver paused)" : "Resumed by sender";
										item.mStatus = nextStatus;
										_log($"[Resumed By Sender] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' ({item.mFileName}) - {nextMsg}");
										_raiseProgress(item, chunkSize, nextStatus, nextMsg, null);
										continue;
									}
									else if (dataFrame.mCommand == P2PCmd.Cancel)
									{
										item._isCancelled = true;
										throw new OperationCanceledException("Cancelled by sender.");
									}
									else if (dataFrame.mCommand == P2PCmd.Error)
									{
										try { await partFs.FlushAsync(CancellationToken.None).ConfigureAwait(false); } catch { }
										_parseServerErrorAndNotify(dataFrame.GetPayloadText(), item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, out P2PErrorCode ec, out string em);

										item.mLastErrorCode = ec;
										item.mLastErrorMessage = em;
										item.mStatus = ec == P2PErrorCode.NetworkDisconnected
											? TransferStatus.Disconnected
											: (ec == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error);
										if (ec == P2PErrorCode.FileExpired) item.mExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);

										string detailMsg = ec == P2PErrorCode.NetworkDisconnected
											? $"{em} (Progress: {item.mProgressPercentage:0.0}%, {item.mCurrentChunkIndex}/{item.mTotalChunks})"
											: em;
										item.mLastErrorMessage = detailMsg;
										_raiseProgress(item, chunkSize, item.mStatus, detailMsg, null, ec);
										return;
									}
								}

								// Verify streaming chunk order
								if (dataFrame.mChunkIndex != chunkIdx)
								{
									string orderErr = $"Chunk sequence mismatch (expected:#{chunkIdx}, received:#{dataFrame.mChunkIndex}).";
									_raiseError(P2PErrorCode.ProtocolError, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, orderErr);
									throw new InvalidDataException(orderErr);
								}

								byte[] chunkData = dataFrame.mPayload;
								if (chunkData != null && chunkData.Length > 0)
								{
									await partFs.WriteAsync(chunkData, 0, chunkData.Length, ct).ConfigureAwait(false);
								}

								int doneCount = chunkIdx + 1;
								item.mCurrentChunkIndex = doneCount;

								// Preserve paused state
								if (item._isPaused || item._isPausedBySender)
								{
									await partFs.FlushAsync(ct).ConfigureAwait(false);
									item.mStatus = item._isPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused;
									continue;
								}

								item.mStatus = TransferStatus.Transferring;

								// Update progress event and log every 500ms
								long nowTicks = DateTime.UtcNow.Ticks;
								double elapsedMs = (nowTicks - item._lastProgressTick) / (double)TimeSpan.TicksPerMillisecond;
								bool shouldNotify = (chunkIdx == startChunk) || (doneCount == item.mTotalChunks) || (elapsedMs >= _progressIntervalMs);

								if (shouldNotify)
								{
									item._lastProgressTick = nowTicks;
									await partFs.FlushAsync(ct).ConfigureAwait(false);

									string resumeNote = startChunk > 0 ? $" [resume from #{startChunk}]" : "";
									_log($"[Chunk Recv] <- peerId:{item.mPeerId}({item.mPeerName}) | chID:{item.mChId} | msgID:{item.mMsgId} ({item.mFileName}) | chunk {doneCount}/{item.mTotalChunks} ({item.mProgressPercentage:0.0}%){resumeNote}");
									_raiseProgress(item, chunkSize, TransferStatus.Transferring, $"Transferring ({doneCount}/{item.mTotalChunks})", null);
								}
							}

							await partFs.FlushAsync(ct).ConfigureAwait(false);
						}

						// Complete file merge: rename ".part" -> target name
						item.mStatus = TransferStatus.Merging;
						_raiseProgress(item, chunkSize, TransferStatus.Merging, "Merging files...", null);

						if (File.Exists(finalFilePath))
						{
							string uniqueName = _getUniqueAvailableFileName(targetDir, desiredFileName);
							finalFilePath = Path.Combine(targetDir, uniqueName);
							item.mFileName = uniqueName;
						}

						File.Move(partFilePath, finalFilePath);

						item.mSavedFilePath = finalFilePath;
						item.mStatus = TransferStatus.Completed;

						// Notify sender of completion (FileCompleted)
						await _sendControlAsync(item, P2PCmd.FileCompleted, item.mTotalChunks).ConfigureAwait(false);

						_log($"[Receive Completed] peerId:{item.mPeerId}({item.mPeerName}) | chID:'{item.mChId}' | msgID:'{item.mMsgId}' -> saved: {finalFilePath}");
						_raiseProgress(item, chunkSize, TransferStatus.Completed, "Receive Completed", finalFilePath);
					}
				}
				catch (OperationCanceledException)
				{
					if (item._isCancelled)
					{
						item.mStatus = TransferStatus.Cancelled;
						_cleanupTempPartFile(partFilePath);
						_log($"[Cancel Completed] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' temp .part file deleted.");
						_raiseProgress(item, chunkSize, TransferStatus.Cancelled, "Cancelled", null);
					}
					else if (item._isTerminatedByControl)
					{
						item.mCurrentChunkIndex = _getSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.mFileSize, item.mTotalChunks);
					}
					else
					{
						int saved = _getSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.mFileSize, item.mTotalChunks);
						item.mCurrentChunkIndex = saved;
						item.mStatus = TransferStatus.Disconnected;
						string resumeHint = item.mIsExpired ? "Cannot resume (expired)" : "reconnect to resume";
						string cancelMsg = $"Connection to sender interrupted ({item.mProgressPercentage:0.0}%, {saved}/{item.mTotalChunks} - {resumeHint}).";
						item.mLastErrorCode = P2PErrorCode.NetworkDisconnected;
						item.mLastErrorMessage = cancelMsg;
						_raiseError(P2PErrorCode.NetworkDisconnected, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, cancelMsg);
						_raiseProgress(item, chunkSize, TransferStatus.Disconnected, cancelMsg, null, P2PErrorCode.NetworkDisconnected);
					}
				}
				catch (Exception ex)
				{
					if (item._isCancelled)
					{
						item.mStatus = TransferStatus.Cancelled;
						_cleanupTempPartFile(partFilePath);
						_log($"[Cancelled] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' temp .part deleted.");
						_raiseProgress(item, chunkSize, TransferStatus.Cancelled, "Cancelled", null);
					}
					else if (item._isTerminatedByControl)
					{
						item.mCurrentChunkIndex = _getSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.mFileSize, item.mTotalChunks);
					}
					else
					{
						int saved = _getSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.mFileSize, item.mTotalChunks);
						item.mCurrentChunkIndex = saved;

						bool isIntegrity = ex is InvalidDataException;
						bool isDisk = ex is UnauthorizedAccessException;
						bool isDisconnect = !isIntegrity && !isDisk && (ex is IOException || ex is SocketException || ex.InnerException is SocketException);

						TransferStatus errStatus = isDisconnect ? TransferStatus.Disconnected : TransferStatus.Error;
						P2PErrorCode errCode = isIntegrity
							? P2PErrorCode.IntegrityCheckFailed
							: (isDisk ? P2PErrorCode.DiskAccessError : (isDisconnect ? P2PErrorCode.NetworkDisconnected : P2PErrorCode.ProtocolError));

						string resumeHint = item.mIsExpired ? "Cannot resume (expired)" : "reconnect to resume";
						string errPrefix = isDisconnect ? "Network disconnected" : (isIntegrity ? "Integrity/decryption error" : (isDisk ? "Disk access/write error" : "Receive error"));
						string errMsg = $"{errPrefix}: {ex.Message} (progress: {item.mProgressPercentage:0.0}%, {saved}/{item.mTotalChunks} chunks saved - {resumeHint})";

						item.mStatus = errStatus;
						item.mLastErrorCode = errCode;
						item.mLastErrorMessage = errMsg;
						_raiseError(errCode, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, errMsg, ex);
						_raiseProgress(item, chunkSize, errStatus, errMsg, null, errCode);
					}
				}
				finally
				{
					// Ensure await StartDownloadAsync() never hangs even on exceptions or early returns
					connectTcs?.TrySetResult(false);

					if (ReferenceEquals(item._client, client))
					{
						if (item.mStatus != TransferStatus.Completed)
						{
							item.mIsConnected = false;
						}
						item._isPaused = false;
						item._isPausedBySender = false;
						item._crypto = null;
						item._stream = null;
						item._client = null;
					}
				}
			}
		}

		private void _log(string msg)
		{
			if (_enableLog)
			{
				OnLog?.Invoke($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
			}			
		}

		private void _raiseError(P2PErrorCode code, string chId, string msgId, string peerId, string peerName, string errorMessage, Exception ex = null)
		{
			_log($"[Error - {code}] {errorMessage}");
			OnError?.Invoke(this, new P2PErrorEventArgs
			{
				mErrorCode = code,
				mChId = chId,
				mMsgId = msgId,
				mPeerId = peerId,
				mPeerName = peerName,
				mErrorMessage = errorMessage,
				mException = ex
			});
		}

		private void _raiseProgress(P2PReceiverItem item, int chunkSize, TransferStatus status, string message, string savedPath, P2PErrorCode errorCode = P2PErrorCode.None)
		{
			long transferred = Math.Min(item.mFileSize, (long)item.mCurrentChunkIndex * chunkSize);
			OnProgress?.Invoke(this, new TransferProgressEventArgs
			{
				mSessionKey = item.mTaskKey,
				mChId = item.mChId,
				mMsgId = item.mMsgId,
				mFileName = item.mFileName ?? item.mMsgId,
				mPeerId = item.mPeerId,
				mPeerName = item.mPeerName,
				mCurrentChunkIndex = item.mCurrentChunkIndex,
				mTotalChunks = item.mTotalChunks,
				mChunkSize = chunkSize,
				mTransferredBytes = transferred,
				mTotalBytes = item.mFileSize,
				mStatus = status,
				mErrorCode = errorCode,
				mExpireTimeUtc = item.mExpireTimeUtc,
				mMessage = message,
				mSavedFilePath = savedPath
			});
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
		public P2PReceiverItem RegisterReceiveFile(
			string serverIp,
			int serverPort,
			string peerId,
			string peerName,
			string chId,
			string msgId,
			string downloadFolder,
			string fileName = null,
			long fileSize = 0,
			DateTime? expireTimeUtc = null)
		{
			TryRegisterReceiveFile(
				serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder,
				out P2PReceiverItem item, out _, fileName, fileSize, expireTimeUtc);
			return item;
		}

		public bool TryRegisterReceiveFile(
			string serverIp,
			int serverPort,
			string peerId,
			string peerName,
			string chId,
			string msgId,
			string downloadFolder,
			out P2PReceiverItem registeredItem,
			out string errorMessage,
			string fileName = null,
			long fileSize = 0,
			DateTime? expireTimeUtc = null)
		{
			registeredItem = null;
			errorMessage = null;

			if (string.IsNullOrWhiteSpace(serverIp) || string.IsNullOrWhiteSpace(peerId) || string.IsNullOrWhiteSpace(peerName) || string.IsNullOrWhiteSpace(chId))
			{
				return false;
			}
			if(string.IsNullOrWhiteSpace(downloadFolder))
			{
				downloadFolder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");
			}

			if (!_validateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out errorMessage))
			{
				return false;
			}

			string normFolder = _normalizePath(downloadFolder);
			string cleanChId = chId.Trim();
			string cleanMsgId = msgId.Trim();
			string taskKey = $"{cleanChId}_{cleanMsgId}";

			string inheritedSavedPath = null;
			string inheritedPartPath = null;
			string inheritedFileName = !string.IsNullOrWhiteSpace(fileName) ? fileName.Trim() : null;

			if (_receiverMap.TryGetValue(taskKey, out var existing))
			{
				existing.RefreshStatus();

				// Ignore duplicate registration if an identical item is already Ready or active
				bool isStillOpen =
					existing.mStatus == TransferStatus.Ready ||
					existing.mStatus == TransferStatus.Connecting ||
					existing.mStatus == TransferStatus.WaitingQueue ||
					existing.mStatus == TransferStatus.Transferring ||
					existing.mStatus == TransferStatus.Paused ||
					existing.mStatus == TransferStatus.PausedBySender ||
					existing.mStatus == TransferStatus.Merging;

				if (isStillOpen && string.Equals(existing.mDownloadFolder, normFolder, StringComparison.OrdinalIgnoreCase))
				{
					registeredItem = existing;
					errorMessage = $"Duplicate receive item ignored (chID:'{cleanChId}', msgID:'{cleanMsgId}', folder:'{normFolder}', status:{existing.mStatus}).";
					_log("[Receive Duplicate Ignored] " + errorMessage);
					return false;
				}

				// Clean up previous inactive session
				try { existing._cts?.Cancel(); } catch { }
				try { existing._client?.Close(); } catch { }

				if (existing.mStatus != TransferStatus.Completed && existing.mStatus != TransferStatus.Cancelled &&
					!string.IsNullOrEmpty(existing.mPartFilePath) && File.Exists(existing.mPartFilePath))
				{
					inheritedSavedPath = existing.mSavedFilePath;
					inheritedPartPath = existing.mPartFilePath;
					if (string.IsNullOrEmpty(inheritedFileName))
					{
						inheritedFileName = existing.mFileName;
					}
				}
			}

			const int defaultChunkSize = 64 * 1024;
			int totalChunks = fileSize > 0 ? Math.Max(1, (int)((fileSize + defaultChunkSize - 1) / defaultChunkSize)) : 0;
			int preSavedChunks = 0;

			if (!string.IsNullOrEmpty(inheritedFileName) && fileSize > 0)
			{
				var partial = CheckPartialFileProgress(normFolder, inheritedFileName, fileSize, defaultChunkSize);
				if (partial.mHasPartialFile)
				{
					preSavedChunks = partial.mSavedChunkCount;
					inheritedPartPath = partial.mPartFilePath;
					inheritedSavedPath = partial.mFinalFilePath;
				}
			}

			var newItem = new P2PReceiverItem
			{
				mTaskKey = taskKey,
				mServerIp = serverIp.Trim(),
				mServerPort = serverPort,
				mPeerId = peerId.Trim(),
				mPeerName = peerName.Trim(),
				mChId = cleanChId,
				mMsgId = cleanMsgId,
				mDownloadFolder = normFolder,
				mFileName = inheritedFileName,
				mFileSize = fileSize,
				mCurrentChunkIndex = preSavedChunks,
				mTotalChunks = totalChunks,
				mSavedFilePath = inheritedSavedPath,
				mPartFilePath = inheritedPartPath,
				mStatus = TransferStatus.Ready,
				mStartedTime = DateTime.Now,
				mExpireTimeUtc = expireTimeUtc ?? DateTime.UtcNow.Add(_validDuration)
			};

			_receiverMap[taskKey] = newItem;
			registeredItem = newItem;

			string fileDesc = !string.IsNullOrEmpty(newItem.mFileName) ? $" file:'{newItem.mFileName}'," : "";
			_log($"[Receive Registered] peerId:{newItem.mPeerId}({newItem.mPeerName}), chID:'{newItem.mChId}', msgID:'{newItem.mMsgId}',{fileDesc} , ttl:{(int)newItem.mRemainingValidTime.TotalMinutes:D2}:{newItem.mRemainingValidTime.Seconds:D2} (total:{_receiverMap.Count})");
			_raiseProgress(newItem, defaultChunkSize, TransferStatus.Ready, "Receive Registered", null);
			return true;
		}

		// Unregisters matching (chId, msgId, peerId) receiver items
		public bool UnregisterFileToReceive(string chId, string msgId, string peerId = null)
		{
			CancelDownload(chId, msgId, peerId);

			int removedCount = 0;
			foreach (var kv in _receiverMap.ToList())
			{
				var item = kv.Value;
				if ((string.IsNullOrEmpty(chId) || item.mChId == chId.Trim()) &&
					(string.IsNullOrEmpty(msgId) || item.mMsgId == msgId.Trim()) &&
					(string.IsNullOrEmpty(peerId) || item.mPeerId == peerId.Trim()))
				{
					if (_receiverMap.TryRemove(kv.Key, out _))
					{
						removedCount++;
						_log($"[Receive Unregistered] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}'");
					}
				}
			}
			return removedCount > 0;
		}

		// Removes finished (Completed, Cancelled, Expired, FileMissing) items from the receive list.
		public void RemoveFinishedReceivers()
		{
			foreach (var kv in _receiverMap.ToList())
			{
				kv.Value.RefreshStatus();
				if (kv.Value.mStatus == TransferStatus.Completed || kv.Value.mStatus == TransferStatus.Cancelled ||
					kv.Value.mStatus == TransferStatus.Expired || kv.Value.mStatus == TransferStatus.FileMissing)
				{
					_receiverMap.TryRemove(kv.Key, out _);
				}
			}
		}

		// Start download for registered file in background (async) without blocking the caller.
		public Task<P2PReceiverItem> StartDownloadAsync(string chId, string msgId, string downloadFolder = null)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId))
			{
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, "chId/msgId missing.");
				return Task.FromResult<P2PReceiverItem>(null);
			}

			string taskKey = $"{chId.Trim()}_{msgId.Trim()}";
			if (!_receiverMap.TryGetValue(taskKey, out var item))
			{
				string unregMsg = $"Unregistered file (chID:'{chId.Trim()}', msgID:'{msgId.Trim()}').";
				_raiseError(P2PErrorCode.UnregisteredFileRequested, chId, msgId, null, null, unregMsg);
				return Task.FromResult<P2PReceiverItem>(null);
			}

			if (!string.IsNullOrWhiteSpace(downloadFolder))
			{
				if (downloadFolder.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
				{
					_raiseError(P2PErrorCode.InvalidParameter, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName,
						$"Invalid download path: '{downloadFolder}'");
					return Task.FromResult<P2PReceiverItem>(null);
				}
				item.mDownloadFolder = _normalizePath(downloadFolder);
			}

			return _startRegisteredItemAsync(item);
		}

		// Registers the file, then starts downloading immediately.
		public Task<P2PReceiverItem> StartDownloadAsync(string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder)
		{
			if (string.IsNullOrWhiteSpace(serverIp) || string.IsNullOrWhiteSpace(peerId) || string.IsNullOrWhiteSpace(peerName) || string.IsNullOrWhiteSpace(chId))
			{
				return Task.FromResult<P2PReceiverItem>(null);
			}
			if (string.IsNullOrWhiteSpace(downloadFolder))
			{
				downloadFolder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");
			}
						
			if (!_validateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out _))
			{
				return Task.FromResult<P2PReceiverItem>(null);
			}

			string normFolder = _normalizePath(downloadFolder);
			string taskKey = $"{chId.Trim()}_{msgId.Trim()}";

			if (_receiverMap.TryGetValue(taskKey, out var existing))
			{
				existing.RefreshStatus();
				bool canUpdateTarget =
					existing.mStatus == TransferStatus.Ready ||
					existing.mStatus == TransferStatus.Disconnected ||
					existing.mStatus == TransferStatus.Error ||
					existing.mStatus == TransferStatus.Cancelled ||
					(existing.mStatus == TransferStatus.Completed && !existing.mIsExpired);

				if (canUpdateTarget && !existing.mIsExpired)
				{
					existing.mServerIp = serverIp.Trim();
					existing.mServerPort = serverPort;
					existing.mPeerId = peerId.Trim();
					existing.mPeerName = peerName.Trim();
					existing.mDownloadFolder = normFolder;
				}

				return _startRegisteredItemAsync(existing);
			}

			var registered = RegisterReceiveFile(serverIp, serverPort, peerId, peerName, chId, msgId, normFolder);
			if (registered == null)
				return Task.FromResult<P2PReceiverItem>(null);

			return _startRegisteredItemAsync(registered);
		}

		public void PauseDownload(string chId = null, string msgId = null, string peerId = null)
		{
			foreach (var item in _receiverMap.Values)
			{
				if ((string.IsNullOrEmpty(chId) || item.mChId == chId) &&
					(string.IsNullOrEmpty(msgId) || item.mMsgId == msgId) &&
					(string.IsNullOrEmpty(peerId) || item.mPeerId == peerId))
				{
					if (item.mStatus == TransferStatus.PausedBySender || item._isPausedBySender)
					{
						_log($"[Already paused] chID:'{item.mChId}', msgID:'{item.mMsgId}'");
						continue;
					}

					if (item.mStatus == TransferStatus.Transferring)
					{
						// Block pause on expired in-progress download (must continue to completion)
						if (item.mIsExpired)
						{
							string expMsg = $"Expired ('{item.mFileName ?? item.mMsgId}')";
							_raiseError(P2PErrorCode.FileExpired, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, expMsg);
							continue;
						}

						item._isPaused = true;
						item.mStatus = TransferStatus.Paused;
						_ = _sendControlAsync(item, P2PCmd.Pause, item.mCurrentChunkIndex);
						_log($"[Receive Paused] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' (chunk {item.mCurrentChunkIndex}/{item.mTotalChunks}, {item.mProgressPercentage:0.0}% saved)");
						_raiseProgress(item, 64 * 1024, TransferStatus.Paused, "Paused", null);
					}
					else if (item.mStatus == TransferStatus.Expired || item.mIsExpired)
					{
						_raiseError(P2PErrorCode.FileExpired, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName,
							$"Expired (chID:'{item.mChId}', msgID:'{item.mMsgId}').");
					}
				}
			}
		}

		public void ResumeDownload(string chId = null, string msgId = null, string peerId = null)
		{
			foreach (var item in _receiverMap.Values)
			{
				if ((string.IsNullOrEmpty(chId) || item.mChId == chId) &&
					(string.IsNullOrEmpty(msgId) || item.mMsgId == msgId) &&
					(string.IsNullOrEmpty(peerId) || item.mPeerId == peerId))
				{
					if (item._isPausedBySender || item.mStatus == TransferStatus.PausedBySender)
					{
						_log($"[Resume blocked] chID:'{item.mChId}', msgID:'{item.mMsgId}'");
						continue;
					}

					if (!item._isPaused && item.mStatus != TransferStatus.Paused)
					{
						if (!string.IsNullOrEmpty(msgId) && (item.mStatus == TransferStatus.Expired || item.mIsExpired))
						{
							string expMsg = $"Expired ('{item.mFileName ?? item.mMsgId}').";
							item.mStatus = TransferStatus.Expired;
							item.mLastErrorCode = P2PErrorCode.FileExpired;
							item.mLastErrorMessage = expMsg;
							_raiseError(P2PErrorCode.FileExpired, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, expMsg);
						}
						continue;
					}

					// Block resume if validity expired while paused
					if (item.mIsExpired)
					{
						item._isPaused = false;
						item._isTerminatedByControl = true;
						item.mStatus = TransferStatus.Expired;
						string expMsg = $"Expired ('{item.mFileName ?? item.mMsgId}')";
						item.mLastErrorCode = P2PErrorCode.FileExpired;
						item.mLastErrorMessage = expMsg;
						_raiseError(P2PErrorCode.FileExpired, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, expMsg);
						_raiseProgress(item, 64 * 1024, TransferStatus.Expired, expMsg, null, P2PErrorCode.FileExpired);
						try { item._cts?.Cancel(); } catch { }
						continue;
					}

					// Check if sender connection dropped while paused
					if (item._client == null || !item._client.Connected || _isSocketDisconnected(item._client))
					{
						item._isPaused = false;
						item._isTerminatedByControl = true;
						item.mStatus = TransferStatus.Disconnected;
						string discMsg = $"Disconnected from sender ({item.mProgressPercentage:0.0}%)";
						item.mLastErrorCode = P2PErrorCode.NetworkDisconnected;
						item.mLastErrorMessage = discMsg;
						_raiseError(P2PErrorCode.NetworkDisconnected, item.mChId, item.mMsgId, item.mPeerId, item.mPeerName, discMsg);
						_raiseProgress(item, 64 * 1024, TransferStatus.Disconnected, discMsg, null, P2PErrorCode.NetworkDisconnected);
						try { item._cts?.Cancel(); } catch { }
						continue;
					}

					item._isPaused = false;
					item.mStatus = TransferStatus.Transferring;
					_ = _sendControlAsync(item, P2PCmd.Resume, item.mCurrentChunkIndex);
					_log($"[Resume Requested] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}' (resuming from chunk {item.mCurrentChunkIndex}, {item.mProgressPercentage:0.0}%)");
					_raiseProgress(item, 64 * 1024, TransferStatus.Transferring, "Resume Requested", null);
				}
			}
		}

		public void CancelDownload(string chId = null, string msgId = null, string peerId = null)
		{
			foreach (var item in _receiverMap.Values)
			{
				if ((string.IsNullOrEmpty(chId) || item.mChId == chId) &&
					(string.IsNullOrEmpty(msgId) || item.mMsgId == msgId) &&
					(string.IsNullOrEmpty(peerId) || item.mPeerId == peerId) &&
					(item.mStatus == TransferStatus.Ready ||
					 item.mStatus == TransferStatus.Connecting ||
					 item.mStatus == TransferStatus.WaitingQueue ||
					 item.mStatus == TransferStatus.Transferring ||
					 item.mStatus == TransferStatus.Paused ||
					 item.mStatus == TransferStatus.PausedBySender))
				{
					bool wasReadyOnly = (item.mStatus == TransferStatus.Ready);
					item._isCancelled = true;
					item._isPaused = false;
					item._isPausedBySender = false;
					item.mStatus = TransferStatus.Cancelled;
					if (!wasReadyOnly)
					{
						try
						{
							_sendControlAsync(item, P2PCmd.Cancel, item.mCurrentChunkIndex).Wait(100);
						}
						catch { }
						try { item._cts?.Cancel(); } catch { }
					}
					else
					{
						_raiseProgress(item, 64 * 1024, TransferStatus.Cancelled, "Cancelled", null);
					}
					_log($"[Receive Cancel] peerId:{item.mPeerId}({item.mPeerName}), chID:'{item.mChId}', msgID:'{item.mMsgId}'");
				}
			}
		}

		// Returns all registered receiver items as a list.
		public List<P2PReceiverItem> GetRegisteredReceiveList(string chId = null)
		{
			var list = _receiverMap.Values.ToList();
			foreach (var item in list)
			{
				item.RefreshStatus();
			}

			if (!string.IsNullOrWhiteSpace(chId))
			{
				list = list.Where(x => x.mChId == chId.Trim()).ToList();
			}
			return list;
		}

		// Returns only active receiver items (Connecting, WaitingQueue, Transferring, Paused, PausedBySender, Merging).
		public List<P2PReceiverItem> GetActiveReceiverList(string chId = null)
		{
			return GetRegisteredReceiveList(chId)
				.Where(x => x.mStatus == TransferStatus.Connecting ||
							x.mStatus == TransferStatus.WaitingQueue ||
							x.mStatus == TransferStatus.Transferring ||
							x.mStatus == TransferStatus.Paused ||
							x.mStatus == TransferStatus.PausedBySender ||
							x.mStatus == TransferStatus.Merging)
				.ToList();
		}

		// Checks whether an interrupted .part file exists
		public PartialDownloadCheckResult CheckPartialFileProgress(string downloadFolder, string fileName, long totalFileSize, int chunkSize = 64 * 1024)
		{
			var result = new PartialDownloadCheckResult
			{
				mFileName = fileName,
				mTotalBytes = totalFileSize
			};

			if (string.IsNullOrWhiteSpace(downloadFolder) || string.IsNullOrWhiteSpace(fileName))
			{
				result.mSummaryMessage = "Invalid filepath.";
				return result;
			}

			try
			{
				if (chunkSize <= 0) chunkSize = 64 * 1024;
				int totalChunks = totalFileSize > 0 ? (int)((totalFileSize + chunkSize - 1) / chunkSize) : 1;
				result.mTotalChunks = totalChunks;

				_splitDirectoryAndFileName(downloadFolder, fileName, out string actualDir, out string actualFileName);
				string finalPath = Path.Combine(actualDir, actualFileName);
				string partPath = finalPath + ".part";
				result.mFileName = actualFileName;
				result.mFinalFilePath = finalPath;
				result.mPartFilePath = partPath;

				// Interrupted .part file exists
				if (File.Exists(partPath))
				{
					long partLen = new FileInfo(partPath).Length;
					int savedChunks = _getSavedChunkIndexFromPartFile(partPath, chunkSize, totalFileSize, totalChunks);
					long validSavedBytes = totalFileSize > 0 ? Math.Min(totalFileSize, (long)savedChunks * chunkSize) : partLen;
					double pct = totalFileSize > 0
						? Math.Min(100.0, validSavedBytes * 100.0 / totalFileSize)
						: 0.0;

					result.mHasPartialFile = true;
					result.mSavedBytes = validSavedBytes;
					result.mSavedChunkCount = savedChunks;
					result.mSavedPercentage = pct;
					result.mSummaryMessage = totalFileSize > 0
						? $"[Partial Found] '{fileName}' -> : {pct:0.0}% ({savedChunks}/{totalChunks} chunks, {P2PSenderNode.FormatBytes(validSavedBytes)} / {P2PSenderNode.FormatBytes(totalFileSize)})"
						: $"[Partial Found] '{fileName}' -> : {P2PSenderNode.FormatBytes(partLen)} ({savedChunks} chunks) ";

					_log(result.mSummaryMessage);
					return result;
				}

				// Completed file already exists
				if (File.Exists(finalPath))
				{
					long finalLen = new FileInfo(finalPath).Length;
					if (totalFileSize <= 0 || finalLen == totalFileSize)
					{
						result.mIsAlreadyCompleted = true;
						result.mSavedBytes = finalLen;
						result.mSavedChunkCount = totalChunks;
						result.mSavedPercentage = 100.0;
						result.mSummaryMessage = $"[Already completed] '{fileName}' ({P2PSenderNode.FormatBytes(finalLen)})";
						_log(result.mSummaryMessage);
						return result;
					}
				}

				// No partial or completed file exists
				result.mHasPartialFile = false;
				result.mSavedPercentage = 0.0;
				result.mSummaryMessage = $"[Download] '{fileName}'";
				_log(result.mSummaryMessage);
				return result;
			}
			catch (Exception ex)
			{
				result.mSummaryMessage = $"Error while checking interrupted file: {ex.Message}";
				return result;
			}
		}

		// Query server metadata by chID/msgID and check local partial progress
		public async Task<PartialDownloadCheckResult> CheckPartialProgressFromServerAsync(
			string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder)
		{
			var result = new PartialDownloadCheckResult { mChId = chId, mMsgId = msgId };

			if (!_validateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out string validationError))
			{
				result.mSummaryMessage = validationError;
				return result;
			}

			// If already registered in memory (_receiverMap) with a known file name and size, check locally right away
			string taskKey = $"{chId.Trim()}_{msgId.Trim()}";
			if (_receiverMap.TryGetValue(taskKey, out var existingItem) && !string.IsNullOrEmpty(existingItem.mFileName) && existingItem.mFileSize > 0)
			{
				var localRes = CheckPartialFileProgress(downloadFolder, existingItem.mFileName, existingItem.mFileSize);
				localRes.mChId = chId;
				localRes.mMsgId = msgId;
				return localRes;
			}

			// Query server via QueryMetaOnly for file name and total size to calculate local .part progress
			using (var client = new TcpClient())
			{
				client.NoDelay = true;
				try
				{
					await _connectWithTimeoutAsync(client, serverIp.Trim(), serverPort, _connectTimeoutMs).ConfigureAwait(false);
					NetworkStream stream = client.GetStream();

					var hsReq = new HandshakeRequest
					{
						mPeerId = peerId.Trim(),
						mPeerName = peerName.Trim(),
						mChId = chId.Trim(),
						mMsgId = msgId.Trim()
					};

					using (var cts = new CancellationTokenSource(_connectTimeoutMs))
					using (var crypto = await P2PCryptoSession.CreateAsClientAsync(stream, cts.Token).ConfigureAwait(false))
					{
						await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.QueryMetaOnly, 0, FrameStreamHelper.SerializeJson(hsReq), cts.Token).ConfigureAwait(false);
						P2PFrame ackFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, cts.Token).ConfigureAwait(false);

						if (ackFrame == null)
						{
							result.mSummaryMessage = "No file metadata response received from server.";
							_log("[Pre-Check Error] " + result.mSummaryMessage);
							return result;
						}

						if (ackFrame.mCommand == P2PCmd.Cancel)
						{
							result.mSummaryMessage = string.IsNullOrWhiteSpace(ackFrame.GetPayloadText())
								? "Transfer was cancelled by the sender." : ackFrame.GetPayloadText();
							_log("[Pre-Check Notice] " + result.mSummaryMessage);
							return result;
						}

						if (ackFrame.mCommand == P2PCmd.Error)
						{
							_parseServerErrorAndNotify(ackFrame.GetPayloadText(), chId, msgId, peerId, peerName, out _, out string parsedMsg);
							result.mSummaryMessage = parsedMsg;
							return result;
						}

						var meta = FrameStreamHelper.DeserializeJson<HandshakeResponse>(ackFrame.GetPayloadText());
						if (meta == null)
						{
							result.mSummaryMessage = "Failed to parse server file metadata.";
							return result;
						}

						var checkRes = CheckPartialFileProgress(downloadFolder, meta.mFileName, meta.mFileSize, meta.mChunkSize);
						checkRes.mChId = chId;
						checkRes.mMsgId = msgId;
						return checkRes;
					}
				}
				catch (Exception ex)
				{
					string errMsg = $"Failed to connect to server ({serverIp}:{serverPort}): {ex.Message}";
					_raiseError(P2PErrorCode.ConnectionFailed, chId, msgId, peerId, peerName, errMsg, ex);
					result.mSummaryMessage = errMsg;
					return result;
				}
			}
		}

		public void Dispose()
		{
			foreach (var kv in _receiverMap)
			{
				try { kv.Value._cts?.Cancel(); } catch { }
			}
			_receiverMap.Clear();
		}
	}
}
