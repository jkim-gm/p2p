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
	// P2P Sender server
	public class P2PSenderNode : IDisposable
	{
		#region  PUBLIC MEMBERS
		public static P2PSenderNode Instance { get; } = new P2PSenderNode();
		public bool IsRunning => _isRunning;
		// Chunk size (default: 64KB).
		public int ChunkSize = 64 * 1024;
		// Maximum concurrent receivers (default: 3).
		public int MaxConcurrentReceivers = 3;
		// Transfer speed limit in KB/s (0 = unlimited).
		public int SpeedLimitKbps = 0;
		#endregion

		#region PRIVATE MEMBERS
		private int _port { get; set; }

		// Validity duration (default: 30 minutes).
		private TimeSpan _validDuration { get; set; } = TimeSpan.FromMinutes(30);

		// OnProgress event interval during Transferring (default: 500ms).
		private double _progressIntervalMs { get; set; } = 500.0;

		private bool _isAllPausedBySender { get; set; }

		// Representative sender status (default: 5s).
		// Automatically reverts to the underlying base status (Transferring or Ready) after this duration.
		private TimeSpan _receiverEventDisplayDuration { get; set; } = TimeSpan.FromSeconds(5);

		private bool _enableLog = false;

		private TcpListener _listener;
		private CancellationTokenSource _cts;
		private bool _isRunning;

		// Registered sender file maps (Key: "{chId}_{msgId}")
		private readonly ConcurrentDictionary<string, RegisteredFileItem> _registeredFiles = new ConcurrentDictionary<string, RegisteredFileItem>();

		// Per-receiver transfer status history map (Key: "{chId}_{msgId}_{peerId}")
		private readonly ConcurrentDictionary<string, SenderTransferStatusItem> _transferStatusMap = new ConcurrentDictionary<string, SenderTransferStatusItem>();

		// Active connected socket sessions map (Key: mSessionKey)
		private readonly ConcurrentDictionary<string, ClientSession> _activeSessions = new ConcurrentDictionary<string, ClientSession>();

		// Concurrent transfer slot and FIFO waiting queue management
		private readonly object _queueLock = new object();
		private int _activeTransferCount = 0;
		private readonly Queue<TaskCompletionSource<bool>> _waitingQueue = new Queue<TaskCompletionSource<bool>>();
		#endregion

		#region EVENT HANDLERS
		// Log output event.
		public event Action<string> OnLog;
		// Transfer progress and status event
		public event EventHandler<TransferProgressEventArgs> OnProgress;
		// Error event
		public event EventHandler<P2PErrorEventArgs> OnError;
		#endregion

		private class ClientSession
		{
			public string mSessionKey { get; set; }
			public string mPeerId { get; set; }
			public string mPeerName { get; set; }
			public string mChId { get; set; }
			public string mMsgId { get; set; }
			public RegisteredFileItem mFileItem { get; set; }
			public int mLastChunkIndex { get; set; }
			public long mLastProgressTick { get; set; }
			public TcpClient mClient { get; set; }
			public NetworkStream mStream { get; set; }
			public P2PCryptoSession mCrypto { get; set; }
			public SemaphoreSlim mWriteLock { get; } = new SemaphoreSlim(1, 1);
			public CancellationTokenSource mCts { get; set; }
			public bool mIsSlotAcquired { get; set; }
			public bool mIsPausedBySender { get; set; }
			public bool mIsPausedByReceiver { get; set; }
			public bool mIsEffectivelyPaused => mIsPausedBySender || mIsPausedByReceiver;
			public bool mIsCancelled { get; set; }
			public bool mIsCompleted { get; set; }
			public bool mIsDisconnected { get; set; }
			public bool mIsTerminatedByControl { get; set; }
		}

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private Task _sendSessionFrameAsync(
			ClientSession session, P2PCmd cmd, int chunkIndex, byte[] payload, CancellationToken ct,
			P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
		{
			int len = payload != null ? payload.Length : 0;
			return _sendSessionFrameAsync(session, cmd, chunkIndex, payload, 0, len, ct, flags, subCode);
		}

		private async Task _sendSessionFrameAsync(
			ClientSession session, P2PCmd cmd, int chunkIndex, byte[] payload, int payloadOffset, int payloadLen, CancellationToken ct,
			P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
		{
			await session.mWriteLock.WaitAsync(ct).ConfigureAwait(false);
			try
			{
				await FrameStreamHelper.WriteFrameAsync(session.mStream, session.mCrypto, cmd, chunkIndex, payload, payloadOffset, payloadLen, ct, flags, subCode).ConfigureAwait(false);
			}
			finally
			{
				session.mWriteLock.Release();
			}
		}

		private Task _sendSessionControlAsync(
			ClientSession session, P2PCmd cmd, int chunkIndex, string textPayload, CancellationToken ct,
			P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
		{
			byte[] payload = string.IsNullOrEmpty(textPayload) ? null : System.Text.Encoding.UTF8.GetBytes(textPayload);
			return _sendSessionFrameAsync(session, cmd, chunkIndex, payload, ct, flags, subCode);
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

		private bool _tryAcquireSlot(out TaskCompletionSource<bool> waiterTcs)
		{
			waiterTcs = null;
			lock (_queueLock)
			{
				if (_activeTransferCount < MaxConcurrentReceivers && _waitingQueue.Count == 0)
				{
					_activeTransferCount++;
					return true;
				}

				waiterTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
				_waitingQueue.Enqueue(waiterTcs);
				return false;
			}
		}

		private void _releaseSlot()
		{
			lock (_queueLock)
			{
				if (_activeTransferCount > 0)
					_activeTransferCount--;
			}
			_processWaitingQueue();
		}

		private void _processWaitingQueue()
		{
			lock (_queueLock)
			{
				while (_activeTransferCount < MaxConcurrentReceivers && _waitingQueue.Count > 0)
				{
					var next = _waitingQueue.Dequeue();
					if (next.TrySetResult(true))
					{
						_activeTransferCount++;
					}
				}
			}
		}

		private SenderFileStatusInfo _buildSenderFileStatusInfo(RegisteredFileItem fileItem)
		{
			int activeTransferringCount = 0;
			int waitingQueueCount = 0;
			int pausedReceiverCount = 0;

			foreach (var kv in _activeSessions)
			{
				var s = kv.Value;
				if (s.mFileItem != fileItem) continue;
				if (s.mIsCancelled || s.mIsCompleted || s.mIsDisconnected || s.mIsTerminatedByControl) continue;

				if (s.mIsEffectivelyPaused)
				{
					pausedReceiverCount++;
				}
				else if (s.mIsSlotAcquired)
				{
					activeTransferringCount++;
				}
				else
				{
					waitingQueueCount++;
				}
			}

			int completedCount = _transferStatusMap.Values.Count(x =>
				x.mChId == fileItem.mChId && x.mMsgId == fileItem.mMsgId && x.mStatus == TransferStatus.Completed);

			SenderFileStatus baseStatus;
			if (fileItem.mIsCancelledBySender)
			{
				baseStatus = SenderFileStatus.CancelledBySender;
			}
			else if (activeTransferringCount > 0)
			{
				baseStatus = SenderFileStatus.Transferring;
			}
			else if (fileItem.mIsExpired)
			{
				baseStatus = SenderFileStatus.Expired;
			}
			else if (!fileItem.mIsSourceFileExists)
			{
				baseStatus = SenderFileStatus.FileMissing;
			}
			else if (fileItem.mIsPausedBySender)
			{
				baseStatus = SenderFileStatus.PausedBySender;
			}
			else
			{
				baseStatus = SenderFileStatus.Ready;
			}

			SenderFileStatus effectiveStatus = baseStatus;
			bool isTransient = false;
			double remainingTransientSec = 0.0;
			string lastPeerId = null;
			string lastPeerName = null;

			bool allowTransient = (baseStatus != SenderFileStatus.CancelledBySender && baseStatus != SenderFileStatus.PausedBySender);
			lock (fileItem._statusLock)
			{
				if (allowTransient && fileItem._transientStatus.HasValue)
				{
					double remSec = (fileItem._transientExpireUtc - DateTime.UtcNow).TotalSeconds;
					if (remSec > 0)
					{
						effectiveStatus = fileItem._transientStatus.Value;
						isTransient = true;
						remainingTransientSec = Math.Round(remSec, 1);
						lastPeerId = fileItem._transientPeerId;
						lastPeerName = fileItem._transientPeerName;
					}
					else
					{
						fileItem._transientStatus = null;
					}
				}
			}

			return new SenderFileStatusInfo
			{
				mChId = fileItem.mChId,
				mMsgId = fileItem.mMsgId,
				mFileName = fileItem.mFileName,
				mStatus = effectiveStatus,
				mBaseStatus = baseStatus,
				mStatusText = _formatSenderFileStatusText(effectiveStatus, activeTransferringCount, waitingQueueCount, lastPeerName),
				mIsTransientReceiverEvent = isTransient,
				mTransientRemainingSeconds = remainingTransientSec,
				mLastEventPeerId = lastPeerId,
				mLastEventPeerName = lastPeerName,
				mActiveTransferringCount = activeTransferringCount,
				mWaitingQueueCount = waitingQueueCount,
				mPausedReceiverCount = pausedReceiverCount,
				mCompletedReceiverCount = completedCount,
				mIsExpired = fileItem.mIsExpired,
				mRemainingValidTime = fileItem.mRemainingValidTime,
				mRemainingValidTimeText = fileItem.mRemainingValidTimeText
			};
		}

		private static string _formatSenderFileStatusText(SenderFileStatus status, int activeCount, int waitingCount, string peerName)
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

		private static TransferStatus _mapSenderFileStatusToTransferStatus(SenderFileStatus status)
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

		private void _recordReceiverTransientEvent(RegisteredFileItem fileItem, SenderFileStatus transientStatus, string peerId, string peerName)
		{
			if (fileItem == null) return;

			TimeSpan displayDuration = _receiverEventDisplayDuration;
			if (displayDuration <= TimeSpan.Zero)
				return;

			long seq;
			lock (fileItem._statusLock)
			{
				seq = ++fileItem._transientSeq;
				fileItem._transientStatus = transientStatus;
				fileItem._transientPeerId = peerId;
				fileItem._transientPeerName = peerName;
				fileItem._transientExpireUtc = DateTime.UtcNow.Add(displayDuration);
			}

			_ = Task.Run(async () =>
			{
				try
				{
					await Task.Delay(displayDuration).ConfigureAwait(false);
					bool reverted = false;
					lock (fileItem._statusLock)
					{
						if (fileItem._transientSeq == seq && fileItem._transientStatus.HasValue)
						{
							fileItem._transientStatus = null;
							reverted = true;
						}
					}

					if (reverted && _registeredFiles.ContainsKey(fileItem.mFileKey))
					{
						_raiseSenderFileStatusProgress(fileItem, isRevertEvent: true);
					}
				}
				catch { }
			});
		}

		private void _clearTransientEvent(RegisteredFileItem fileItem, string onlyIfPeerId = null)
		{
			if (fileItem == null) return;
			lock (fileItem._statusLock)
			{
				if (!string.IsNullOrEmpty(onlyIfPeerId) &&
					!string.Equals(fileItem._transientPeerId, onlyIfPeerId, StringComparison.OrdinalIgnoreCase))
				{
					return;
				}
				fileItem._transientSeq++;
				fileItem._transientStatus = null;
			}
		}

		private async Task _acceptClientsLoopAsync(CancellationToken ct)
		{
			while (!ct.IsCancellationRequested && _isRunning)
			{
				try
				{
					TcpClient client = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);
					_ = Task.Run(() => _handleClientSessionAsync(client, ct));
				}
				catch
				{
					if (ct.IsCancellationRequested || !_isRunning) break;
				}
			}
		}

		private async Task _handleClientSessionAsync(TcpClient tcpClient, CancellationToken serverCt)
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

					// 0. Ephemeral ECDH key exchange -> all subsequent metadata and file chunks use AES-256 + HMAC-128
					using (var crypto = await P2PCryptoSession.CreateAsServerAsync(stream, ct).ConfigureAwait(false))
					{
						// 1. Receive Handshake or QueryMetaOnly frame from receiver (auto-decrypted)
						P2PFrame hsFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
						if (hsFrame == null || (hsFrame.mCommand != P2PCmd.Handshake && hsFrame.mCommand != P2PCmd.QueryMetaOnly))
							return;

						bool isMetaQueryOnly = (hsFrame.mCommand == P2PCmd.QueryMetaOnly);
						var req = FrameStreamHelper.DeserializeJson<HandshakeRequest>(hsFrame.GetPayloadText());
						if (req == null)
						{
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Error, 0, "INVALID_PARAM:Invalid Handshake request payload.", ct).ConfigureAwait(false);
							return;
						}

						peerId = string.IsNullOrWhiteSpace(req.mPeerId) ? "UnknownID" : req.mPeerId.Trim();
						peerName = string.IsNullOrWhiteSpace(req.mPeerName) ? "UnknownName" : req.mPeerName.Trim();
						chId = string.IsNullOrWhiteSpace(req.mChId) ? "DEFAULT_CH" : req.mChId.Trim();
						msgId = (req.mMsgId ?? "").Trim();
						int startChunk = hsFrame.mChunkIndex;

						if (!isMetaQueryOnly)
						{
							_log($"[Receiver Request (ECDH+AES256)] peerId='{peerId}', peerName='{peerName}', chID='{chId}', msgID='{msgId}'");
						}

						// 2. Verify that the requested (chId, msgId) file is registered
						string fileKey = BuildFileKey(chId, msgId);
						if (!_registeredFiles.TryGetValue(fileKey, out fileItem))
						{
							string unregMsg = $"Requested file is not registered on sender server (chID:'{chId}', msgID:'{msgId}').";
							_raiseError(P2PErrorCode.UnregisteredFileRequested, chId, msgId, peerId, peerName,
								$"Rejected unregistered file request from {peerName}({peerId}) for (chID:'{chId}', msgID:'{msgId}').");
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Error, 0, "UNREGISTERED:" + unregMsg, ct).ConfigureAwait(false);
							return;
						}

						// 2-1. Reject if the sender has already cancelled this file
						if (fileItem.mIsCancelledBySender)
						{
							string cancelMsg = $"File transfer was cancelled by sender (chID:'{chId}', msgID:'{msgId}', file:'{fileItem.mFileName}').";
							_log($"[Cancelled File Rejected] peer {peerName}({peerId}) | {cancelMsg}");
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Cancel, 0, cancelMsg, ct).ConfigureAwait(false);
							return;
						}

						// 3. Verify that the 30-minute validity window has not expired
						if (fileItem.mIsExpired)
						{
							string expMsg = $"Cannot transfer file because validity (30 min) has expired (chID:'{chId}', msgID:'{msgId}', file:'{fileItem.mFileName}').";
							_raiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
							if (!isMetaQueryOnly)
							{
								_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
							}
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Error, 0, "EXPIRED:" + expMsg, ct).ConfigureAwait(false);
							return;
						}

						// 4. Verify that the source file still exists on disk
						if (!File.Exists(fileItem.mLocalSourcePath))
						{
							string missingMsg = $"Source file ('{fileItem.mFileName}') not found on sender PC (deleted or moved).";
							_raiseError(P2PErrorCode.SourceFileNotFound, chId, msgId, peerId, peerName, missingMsg);
							if (!isMetaQueryOnly)
							{
								_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.FileMissing, missingMsg, true, P2PErrorCode.SourceFileNotFound);
							}
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.Error, 0, "FILE_MISSING:" + missingMsg, ct).ConfigureAwait(false);
							return;
						}

						// 5. Send file metadata (HandshakeAck) to receiver (AES-256 encrypted)
						bool initiallyPausedBySender = fileItem.mIsPausedBySender;
						var ackMeta = new HandshakeResponse
						{
							mChId = fileItem.mChId,
							mMsgId = fileItem.mMsgId,
							mFileName = fileItem.mFileName,
							mFileSize = fileItem.mFileSize,
							mChunkSize = fileItem.mChunkSize,
							mTotalChunks = fileItem.mTotalChunks,
							mCreatedUtcTicks = fileItem.mCreatedUtcTicks,
							mExpireUtcTicks = fileItem.mExpireUtcTicks,
							mIsPausedBySender = initiallyPausedBySender
						};

						if (isMetaQueryOnly)
						{
							await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCmd.HandshakeAck, 0, FrameStreamHelper.SerializeJson(ackMeta), ct).ConfigureAwait(false);
							return;
						}

						session = new ClientSession
						{
							mSessionKey = sessionKey,
							mPeerId = peerId,
							mPeerName = peerName,
							mChId = chId,
							mMsgId = msgId,
							mFileItem = fileItem,
							mLastChunkIndex = startChunk,
							mClient = tcpClient,
							mStream = stream,
							mCrypto = crypto,
							mCts = sessionCts,
							mIsPausedBySender = initiallyPausedBySender
						};
						_activeSessions[sessionKey] = session;

						await _sendSessionControlAsync(session, P2PCmd.HandshakeAck, startChunk, FrameStreamHelper.SerializeJson(ackMeta), ct).ConfigureAwait(false);

						// 5-1. If the sender is already paused when a receiver connects:
						//      Do not send data chunks; immediately send PausedBySender and wait until sender resumes
						if (session.mIsPausedBySender)
						{
							await _sendSessionControlAsync(session, P2PCmd.Pause, startChunk, "PAUSED_BY_SENDER", ct, P2PFrameFlags.SenderControl).ConfigureAwait(false);
							_log($"[Held - Sender Paused] peerId:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' ({fileItem.mFileName}) - sender is paused; sent PausedBySender status.");
							_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.PausedBySender, "송신자에 의해 일시정지됨 (재개 대기 중)");

							while (session.mIsPausedBySender && !ct.IsCancellationRequested && !session.mIsCancelled)
							{
								if (tcpClient.Available > 0)
								{
									P2PFrame preFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
									if (preFrame == null)
										throw new IOException("Receiver disconnected while waiting in sender-paused state.");

									if (preFrame.mCommand == P2PCmd.Cancel)
									{
										session.mIsCancelled = true;
										_log($"[Receiver Cancelled] peer {peerName}({peerId}) | chID:{chId} | msgID:{msgId} cancelled while waiting in pause.");
										_recordReceiverTransientEvent(fileItem, SenderFileStatus.CancelledByReceiver, peerId, peerName);
										_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Cancelled, "수신자가 취소함");
										return;
									}
								}
								else if (_isSocketDisconnected(tcpClient))
								{
									throw new IOException("Receiver disconnected while waiting in sender-paused state.");
								}

								await Task.Delay(50, ct).ConfigureAwait(false);
							}

							if (session.mIsCancelled || ct.IsCancellationRequested)
								return;

							if (fileItem.mIsExpired)
							{
								session.mIsTerminatedByControl = true;
								string expMsg = $"Cannot start transfer because validity (30 min) has expired (chID:'{chId}', msgID:'{msgId}', file:'{fileItem.mFileName}').";
								_raiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
								_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
								await _sendSessionControlAsync(session, P2PCmd.Error, startChunk, "EXPIRED:" + expMsg, CancellationToken.None).ConfigureAwait(false);
								return;
							}
						}

						// 6. Enforce concurrent receiver limit (send WaitQueue and wait for a slot if full)
						if (!_tryAcquireSlot(out TaskCompletionSource<bool> waiterTcs))
						{
							_log($"[Queued] peerId:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' - waiting for concurrent limit ({MaxConcurrentReceivers})...");
							_raiseProgress(sessionKey, fileItem, peerId, peerName, startChunk, TransferStatus.WaitingQueue, "동시 전송 제한 대기 중");
							await _sendSessionControlAsync(session, P2PCmd.WaitQueue, startChunk, "동시 전송 제한 대기 중...", ct).ConfigureAwait(false);

							using (ct.Register(() => waiterTcs.TrySetCanceled()))
							{
								await waiterTcs.Task.ConfigureAwait(false);
							}
						}
						slotAcquired = true;
						session.mIsSlotAcquired = true;

						// 7. Slot acquired -> send QueueReady
						_log($"[Queue Ready] peerId:{peerId}({peerName}), chID:'{chId}', msgID:'{msgId}' ({fileItem.mFileName}) ready for streaming...");
						await _sendSessionControlAsync(session, P2PCmd.QueueReady, startChunk, "READY", ct).ConfigureAwait(false);

						// 8. Separate control-read loop and file-streaming send task
						tcpClient.SendBufferSize = 256 * 1024;
						Task streamTask = null;
						Exception streamException = null;
						var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

						try
						{
							while (!ct.IsCancellationRequested && !session.mIsCancelled)
							{
								P2PFrame reqFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
								if (reqFrame == null)
								{
									if (streamException != null) throw streamException;
									throw new IOException("Network connection to receiver was unexpectedly closed.");
								}

								switch (reqFrame.mCommand)
								{
									case P2PCmd.RequestChunk:
										{
											int requestedStartChunk = reqFrame.mChunkIndex;
											if (requestedStartChunk < 0 || requestedStartChunk >= fileItem.mTotalChunks)
											{
												await _sendSessionControlAsync(session, P2PCmd.Error, requestedStartChunk, $"INVALID_CHUNK:Invalid starting chunk index ({requestedStartChunk}) requested.", ct).ConfigureAwait(false);
												break;
											}

											// Start streaming send task upon receiving initial starting chunk index
											if (streamTask == null)
											{
												_log($"[Stream Send Start] -> {peerName}({peerId}) | chID:{chId} | msgID:{msgId} ({fileItem.mFileName}) | chunks:{requestedStartChunk}..{fileItem.mTotalChunks - 1} (total:{fileItem.mTotalChunks})");
												streamTask = Task.Run(async () =>
												{
													try
													{
														await _streamFileChunksAsync(session, requestedStartChunk, streamCts.Token).ConfigureAwait(false);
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

									case P2PCmd.Pause:
										if (fileItem.mIsExpired)
										{
											_log($"[Pause Rejected] peer {peerName}({peerId}) | chID:{chId}, msgID:{msgId} - cannot pause expired file.");
											break;
										}
										session.mIsPausedByReceiver = true;
										_log($"[Receiver Paused] peer {peerName}({peerId}) | chID:{chId} | msgID:{msgId} paused (chunk {reqFrame.mChunkIndex}/{fileItem.mTotalChunks})");
										_recordReceiverTransientEvent(fileItem, SenderFileStatus.PausedByReceiver, peerId, peerName);
										_raiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.mChunkIndex,
											session.mIsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused,
											session.mIsPausedBySender ? "송신자 및 수신자 모두 일시정지됨" : "수신자가 일시정지함");
										break;

									case P2PCmd.Resume:
										if (fileItem.mIsExpired)
										{
											string expMsg = $"Cannot resume transfer because validity (30 min) has expired (chID:'{chId}', msgID:'{msgId}').";
											_raiseError(P2PErrorCode.FileExpired, chId, msgId, peerId, peerName, expMsg);
											_raiseProgress(sessionKey, fileItem, peerId, peerName, session.mLastChunkIndex, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
											await _sendSessionControlAsync(session, P2PCmd.Error, session.mLastChunkIndex, "EXPIRED:" + expMsg, ct).ConfigureAwait(false);
											return;
										}
										session.mIsPausedByReceiver = false;
										_clearTransientEvent(fileItem, onlyIfPeerId: peerId);
										_log($"[Receiver Resumed] peer {peerName}({peerId}) | chID:{chId} | msgID:{msgId} requested resume (from chunk #{reqFrame.mChunkIndex})");
										if (session.mIsPausedBySender)
										{
											_raiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.mChunkIndex, TransferStatus.PausedBySender, "송신자에 의해 일시정지 상태 유지 중");
										}
										else
										{
											_raiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.mChunkIndex, TransferStatus.Transferring, "전송 재개됨");
										}
										break;

									case P2PCmd.Cancel:
										session.mIsCancelled = true;
										try { streamCts.Cancel(); } catch { }
										_log($"[Receiver Cancelled] peer {peerName}({peerId}) | chID:{chId} | msgID:{msgId} cancelled transfer.");
										_recordReceiverTransientEvent(fileItem, SenderFileStatus.CancelledByReceiver, peerId, peerName);
										_raiseProgress(sessionKey, fileItem, peerId, peerName, reqFrame.mChunkIndex, TransferStatus.Cancelled, "수신자가 취소함");
										return;

									case P2PCmd.FileCompleted:
										session.mIsCompleted = true;
										try { streamCts.Cancel(); } catch { }
										_log($"[Send Completed] -> {peerName}({peerId}) | chID:{chId} | msgID:{msgId} ({fileItem.mFileName}) all {fileItem.mTotalChunks} chunks sent and merged!");
										_recordReceiverTransientEvent(fileItem, SenderFileStatus.CompletedByReceiver, peerId, peerName);
										_raiseProgress(sessionKey, fileItem, peerId, peerName, fileItem.mTotalChunks, TransferStatus.Completed, "전송 완료");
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
					if (session != null) session.mIsDisconnected = true;
					if (fileItem != null && (session == null || (!session.mIsCancelled && !session.mIsTerminatedByControl)))
					{
						int lastIdx = session != null ? session.mLastChunkIndex : 0;
						double savedPct = fileItem.mTotalChunks > 0 ? (lastIdx * 100.0 / fileItem.mTotalChunks) : 0.0;
						bool isIntegrityOrProto = ex is InvalidDataException;
						P2PErrorCode errCode = isIntegrityOrProto ? P2PErrorCode.IntegrityCheckFailed : P2PErrorCode.NetworkDisconnected;
						TransferStatus errStatus = isIntegrityOrProto ? TransferStatus.Error : TransferStatus.Disconnected;

						string errMsg = isIntegrityOrProto
							? $"Data integrity/protocol error during send: {ex.Message} ({savedPct:0.0}%, {lastIdx}/{fileItem.mTotalChunks} chunks)"
							: $"Network connection to receiver lost: {ex.Message} (sent: {savedPct:0.0}%, {lastIdx}/{fileItem.mTotalChunks} chunks - resumable on reconnect)";

						_raiseError(errCode, chId, msgId, peerId, peerName, errMsg, ex);
						_recordReceiverTransientEvent(fileItem, SenderFileStatus.DisconnectedByReceiver, peerId, peerName);
						_raiseProgress(sessionKey, fileItem, peerId, peerName, lastIdx, errStatus, errMsg, true, errCode);
					}
				}
				finally
				{
					_activeSessions.TryRemove(sessionKey, out _);
					if (slotAcquired)
					{
						_releaseSlot();
					}
				}
			}
		}

		private async Task _streamFileChunksAsync(ClientSession session, int startChunk, CancellationToken ct)
		{
			var fileItem = session.mFileItem;
			byte[] readBuf = new byte[fileItem.mChunkSize];

			var throttleSw = System.Diagnostics.Stopwatch.StartNew();
			long bytesSentForThrottle = 0;
			int lastSpeedLimit = SpeedLimitKbps;

			using (var fs = new FileStream(fileItem.mLocalSourcePath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, useAsync: true))
			{
				long startOffset = (long)startChunk * fileItem.mChunkSize;
				if (startOffset > 0 && startOffset < fileItem.mFileSize)
				{
					fs.Seek(startOffset, SeekOrigin.Begin);
				}

				for (int chunkIdx = startChunk; chunkIdx < fileItem.mTotalChunks; chunkIdx++)
				{
					ct.ThrowIfCancellationRequested();
					if (session.mIsCancelled) break;

					// Wait until both sender and receiver pause flags are cleared
					if (session.mIsEffectivelyPaused)
					{
						while (session.mIsEffectivelyPaused && !ct.IsCancellationRequested && !session.mIsCancelled)
						{
							await Task.Delay(50, ct).ConfigureAwait(false);
						}
						if (session.mIsCancelled || ct.IsCancellationRequested) break;

						// Reset speed throttling baseline upon resume
						throttleSw.Restart();
						bytesSentForThrottle = 0;
					}

					int bytesRead = 0;
					if (fileItem.mFileSize > 0)
					{
						long remaining = fileItem.mFileSize - ((long)chunkIdx * fileItem.mChunkSize);
						int expectedRead = (int)Math.Min(fileItem.mChunkSize, Math.Max(0, remaining));
						while (bytesRead < expectedRead)
						{
							int r = await fs.ReadAsync(readBuf, bytesRead, expectedRead - bytesRead, ct).ConfigureAwait(false);
							if (r == 0) break;
							bytesRead += r;
						}
					}

					// Full AES-256 encryption + HMAC-128 auth tag are applied automatically inside _sendSessionFrameAsync
					await _sendSessionFrameAsync(session, P2PCmd.DataChunk, chunkIdx, readBuf, 0, bytesRead, ct).ConfigureAwait(false);

					int doneCount = chunkIdx + 1;
					session.mLastChunkIndex = doneCount;
					double pct = fileItem.mTotalChunks > 0 ? (doneCount * 100.0 / fileItem.mTotalChunks) : 100.0;

					// Apply cumulative byte-based transfer speed throttling (KB/s)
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

					if (session.mIsEffectivelyPaused)
					{
						TransferStatus pauseStatus = session.mIsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused;
						string pauseMsg = session.mIsPausedBySender ? "송신자에 의해 일시정지됨" : "수신자가 일시정지함";
						_raiseProgress(session.mSessionKey, fileItem, session.mPeerId, session.mPeerName, doneCount, pauseStatus, pauseMsg, false);
						continue;
					}

					// Update progress event and log every 500ms (_progressIntervalMs), or on first/last chunk of session
					long nowTicks = DateTime.UtcNow.Ticks;
					double elapsedMs = (nowTicks - session.mLastProgressTick) / (double)TimeSpan.TicksPerMillisecond;
					bool shouldNotify = (chunkIdx == startChunk) || (doneCount == fileItem.mTotalChunks) || (elapsedMs >= _progressIntervalMs);

					if (shouldNotify)
					{
						session.mLastProgressTick = nowTicks;
						_log($"[Chunk Sent] -> {session.mPeerName}({session.mPeerId}) | chID:{session.mChId} | msgID:{session.mMsgId} ({fileItem.mFileName}) | chunk {doneCount}/{fileItem.mTotalChunks} ({pct:0.0}%)");
					}

					_raiseProgress(session.mSessionKey, fileItem, session.mPeerId, session.mPeerName, doneCount, TransferStatus.Transferring, $"전송 중 ({doneCount}/{fileItem.mTotalChunks})", shouldNotify);
				}

				await session.mStream.FlushAsync(ct).ConfigureAwait(false);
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

		private void _raiseSenderFileStatusProgress(RegisteredFileItem fileItem, bool isRevertEvent = false)
		{
			if (fileItem == null) return;
			var st = _buildSenderFileStatusInfo(fileItem);
			TransferStatus mappedStatus = _mapSenderFileStatusToTransferStatus(st.mStatus);
			string msg = isRevertEvent ? $"Sender Restored: {st.mStatusText}" : st.mStatusText;

			OnProgress?.Invoke(this, new TransferProgressEventArgs
			{
				mSessionKey = fileItem.mFileKey,
				mChId = fileItem.mChId,
				mMsgId = fileItem.mMsgId,
				mFileName = fileItem.mFileName,
				mPeerId = st.mLastEventPeerId ?? "",
				mPeerName = st.mLastEventPeerName ?? "",
				mCurrentChunkIndex = 0,
				mTotalChunks = fileItem.mTotalChunks,
				mChunkSize = fileItem.mChunkSize,
				mTransferredBytes = 0,
				mTotalBytes = fileItem.mFileSize,
				mStatus = mappedStatus,
				mErrorCode = st.mStatus == SenderFileStatus.Expired ? P2PErrorCode.FileExpired : P2PErrorCode.None,
				mExpireTimeUtc = fileItem.mExpireTimeUtc,
				mMessage = msg,
				mSenderStatus = st.mStatus,
				mSenderBaseStatus = st.mBaseStatus,
				mSenderStatusText = st.mStatusText,
				mActiveTransferringCount = st.mActiveTransferringCount,
				mIsSenderStatusRevertEvent = isRevertEvent
			});
		}

		private void _raiseProgress(string sessionKey, RegisteredFileItem item, string peerId, string peerName, int completedChunks, TransferStatus status, string message, bool fireEvent = true, P2PErrorCode errorCode = P2PErrorCode.None)
		{
			string mapKey = $"{item.mChId}_{item.mMsgId}_{peerId}";
			_transferStatusMap[mapKey] = new SenderTransferStatusItem
			{
				mSessionKey = sessionKey,
				mChId = item.mChId,
				mMsgId = item.mMsgId,
				mFileName = item.mFileName,
				mFileSize = item.mFileSize,
				mPeerId = peerId,
				mPeerName = peerName,
				mCurrentChunkIndex = completedChunks,
				mTotalChunks = item.mTotalChunks,
				mStatus = status,
				mExpireTimeUtc = item.mExpireTimeUtc
			};

			if (!fireEvent) return;

			long transferred = Math.Min(item.mFileSize, (long)completedChunks * item.mChunkSize);
			var senderStatusInfo = _buildSenderFileStatusInfo(item);
			OnProgress?.Invoke(this, new TransferProgressEventArgs
			{
				mSessionKey = sessionKey,
				mChId = item.mChId,
				mMsgId = item.mMsgId,
				mFileName = item.mFileName,
				mPeerId = peerId,
				mPeerName = peerName,
				mCurrentChunkIndex = completedChunks,
				mTotalChunks = item.mTotalChunks,
				mChunkSize = item.mChunkSize,
				mTransferredBytes = transferred,
				mTotalBytes = item.mFileSize,
				mStatus = status,
				mErrorCode = errorCode,
				mExpireTimeUtc = item.mExpireTimeUtc,
				mMessage = message,
				mSenderStatus = senderStatusInfo.mStatus,
				mSenderBaseStatus = senderStatusInfo.mBaseStatus,
				mSenderStatusText = senderStatusInfo.mStatusText,
				mActiveTransferringCount = senderStatusInfo.mActiveTransferringCount
			});
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
		public static string BuildFileKey(string chId, string msgId)
		{
			return $"{(chId ?? "").Trim()}_{(msgId ?? "").Trim()}";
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

		// Opens the P2P sender TCP listener.
		public bool StartServer(int port, string bindIp = "127.0.0.1")
		{
			if (_isRunning)
			{
				_log($"[Server Notice] P2P sender server is already running on port {_port}.");
				return true;
			}

			if (port <= 0 || port > 65535)
			{
				_raiseError(P2PErrorCode.InvalidParameter, null, null, null, null,
					$"Invalid port number ({port}). Port must be between 1 and 65535.");
				return false;
			}

			IPAddress ip = IPAddress.Any;
			if (!string.IsNullOrWhiteSpace(bindIp))
			{
				string trimmedIp = bindIp.Trim();
				if (trimmedIp == "127.0.0.1" || trimmedIp.Equals("localhost", StringComparison.OrdinalIgnoreCase))
				{
					ip = IPAddress.Loopback; // Avoid Windows Firewall prompt during local loopback testing
				}
				else if (trimmedIp == "0.0.0.0" || trimmedIp == "*")
				{
					ip = IPAddress.Any;
				}
				else if (!IPAddress.TryParse(trimmedIp, out ip))
				{
					_raiseError(P2PErrorCode.InvalidParameter, null, null, null, null,
						$"Invalid bind IP address format ('{bindIp}'). Please provide a valid IPv4 address.");
					return false;
				}
			}

			try
			{
				_port = port;
				_cts = new CancellationTokenSource();
				_listener = new TcpListener(ip, port);
				_listener.Start();
				_isRunning = true;

				_log($"[Server Started] P2P sender listening on {ip}:{port} (chunkSize={ChunkSize / 1024}KB, maxConcurrent={MaxConcurrentReceivers})");
				Task.Run(() => _acceptClientsLoopAsync(_cts.Token));
				return true;
			}
			catch (SocketException sockEx)
			{
				_isRunning = false;
				_raiseError(P2PErrorCode.ServerBindError, null, null, null, null,
					$"Failed to open server port ({ip}:{port}): port already in use or cannot bind IP. ({sockEx.Message})", sockEx);
				return false;
			}
			catch (Exception ex)
			{
				_isRunning = false;
				_raiseError(P2PErrorCode.ServerBindError, null, null, null, null,
					$"Unexpected error while starting server: {ex.Message}", ex);
				return false;
			}
		}

		// Stops the sender TCP listener and closes all active client connections.
		public void StopServer()
		{
			if (!_isRunning) return;
			_isRunning = false;

			try { _cts?.Cancel(); } catch { }
			try { _listener?.Stop(); } catch { }

			foreach (var kv in _activeSessions)
			{
				var s = kv.Value;
				s.mIsTerminatedByControl = true;
				try
				{
					if (s.mCrypto != null && s.mStream != null)
					{
						_sendSessionControlAsync(s, P2PCmd.Error, s.mLastChunkIndex, "SERVER_STOPPED:Sender server stopped; connection closed.", CancellationToken.None).Wait(100);
					}
				}
				catch { }
				try { s.mCts?.Cancel(); } catch { }
				try { s.mClient?.Close(); } catch { }

				if (s.mFileItem != null && !s.mIsCancelled)
				{
					_raiseProgress(s.mSessionKey, s.mFileItem, s.mPeerId, s.mPeerName, s.mLastChunkIndex, TransferStatus.Disconnected, "STOPPED BY SENDER", true, P2PErrorCode.NetworkDisconnected);
				}
			}
			_activeSessions.Clear();

			_isAllPausedBySender = false;
			foreach (var f in _registeredFiles.Values)
			{
				f.mIsPausedBySender = false;
			}

			lock (_queueLock)
			{
				_activeTransferCount = 0;
				while (_waitingQueue.Count > 0)
				{
					_waitingQueue.Dequeue().TrySetCanceled();
				}
			}

			_log("[Server Stopped]");
		}

		// Registers a file with (chId, msgId) on the sender server (default validity: 30 minutes).
		public RegisteredFileItem RegisterFile(string chId, string msgId, string filePath)
		{
			TryRegisterFile(chId, msgId, filePath, out RegisteredFileItem item, out _);
			return item;
		}

		public bool TryRegisterFile(string chId, string msgId, string filePath, out RegisteredFileItem registeredItem, out string errorMessage)
		{
			registeredItem = null;
			errorMessage = null;

			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId))
			{
				errorMessage = "chID or msgID is empty.";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
				return false;
			}
			if (string.IsNullOrWhiteSpace(filePath))
			{
				errorMessage = $"File path is empty (chID:'{chId}', msgID:'{msgId}').";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
				return false;
			}

			try
			{
				string cleanPath = filePath.Trim().Trim('"');
				if (cleanPath.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
				{
					errorMessage = $"Invalid file path: '{filePath}'";
					_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage);
					return false;
				}

				if (!File.Exists(cleanPath))
				{
					errorMessage = $"No Exist file: '{cleanPath}' (chID:'{chId}', msgID:'{msgId}').";
					_raiseError(P2PErrorCode.SourceFileNotFound, chId, msgId, null, null, errorMessage);
					return false;
				}

				var fi = new FileInfo(cleanPath);
				string key = BuildFileKey(chId, msgId);

				// Check if already registered and not expired
				if (_registeredFiles.TryGetValue(key, out var existingItem))
				{
					if (string.Equals(existingItem.mLocalSourcePath, fi.FullName, StringComparison.OrdinalIgnoreCase) && !existingItem.mIsExpired)
					{
						registeredItem = existingItem;
						errorMessage = $"Duplicate Ignored (chID:'{chId.Trim()}', msgID:'{msgId.Trim()}', path:'{fi.FullName}').";
						_log("[Duplicate Ignored] " + errorMessage);
						return false;
					}
				}

				// Pre-verify file read access permissions
				using (var testFs = new FileStream(fi.FullName, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
				{
				}

				int currentChunkSize = ChunkSize > 0 ? ChunkSize : 64 * 1024;
				int totalChunks = (int)((fi.Length + currentChunkSize - 1) / currentChunkSize);
				if (totalChunks == 0) totalChunks = 1;

				var nowUtc = DateTime.UtcNow;
				registeredItem = new RegisteredFileItem
				{
					mChId = chId.Trim(),
					mMsgId = msgId.Trim(),
					mFileName = fi.Name,
					mLocalSourcePath = fi.FullName,
					mFileSize = fi.Length,
					mChunkSize = currentChunkSize,
					mTotalChunks = totalChunks,
					mCreatedUtcTicks = nowUtc.Ticks,
					mExpireUtcTicks = nowUtc.Add(_validDuration).Ticks,
					mIsPausedBySender = _isAllPausedBySender
				};

				_registeredFiles[key] = registeredItem;
				_log($"[File Registered] chID='{registeredItem.mChId}', msgID='{registeredItem.mMsgId}', file='{registeredItem.mFileName}', size={FormatBytes(registeredItem.mFileSize)} (chunks:{registeredItem.mTotalChunks}, ttl:{(int)registeredItem.mRemainingValidTime.TotalMinutes:D2}:{registeredItem.mRemainingValidTime.Seconds:D2})");
				return true;
			}
			catch (UnauthorizedAccessException authEx)
			{
				errorMessage = $"Access denied reading file '{filePath}': {authEx.Message}";
				_raiseError(P2PErrorCode.DiskAccessError, chId, msgId, null, null, errorMessage, authEx);
				return false;
			}
			catch (IOException ioEx)
			{
				errorMessage = $"Locked by another process and cannot be read: '{filePath}' ({ioEx.Message})";
				_raiseError(P2PErrorCode.DiskAccessError, chId, msgId, null, null, errorMessage, ioEx);
				return false;
			}
			catch (Exception ex)
			{
				errorMessage = $"Error registering file ('{filePath}'): {ex.Message}";
				_raiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, errorMessage, ex);
				return false;
			}
		}

		// Unregisters a registered sender file (chId, msgId).
		public bool UnregisterFile(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId))
			{
				_log("[Unregister Failed] chID or msgID is empty.");
				return false;
			}

			string key = BuildFileKey(chId, msgId);
			if (_registeredFiles.TryRemove(key, out var removed))
			{
				// Cancel any active transfer sessions for this file
				CancelTransfer(removed.mChId, removed.mMsgId);

				// Clean up entries in the transfer status map
				foreach (var kv in _transferStatusMap.ToList())
				{
					if (kv.Value.mChId == removed.mChId && kv.Value.mMsgId == removed.mMsgId)
					{
						_transferStatusMap.TryRemove(kv.Key, out _);
					}
				}

				_log($"[File Unregistered] chID='{removed.mChId}', msgID='{removed.mMsgId}', file='{removed.mFileName}' unregistered.");
				return true;
			}
			else
			{
				_log($"[Unregister Notice] File is not registered (chID:'{chId.Trim()}', msgID:'{msgId.Trim()}').");
				return false;
			}
		}

		// Unregisters all registered sender files.
		public void UnregisterAllFiles()
		{
			foreach (var item in _registeredFiles.Values.ToList())
			{
				UnregisterFile(item.mChId, item.mMsgId);
			}
			_registeredFiles.Clear();
			_transferStatusMap.Clear();
			_log("[Unregister All] All registered sender files have been cleared.");
		}

		// Pauses transfers from the sender side for all receivers
		public void PauseTransfer(string chId = null, string msgId = null)
		{
			bool isGlobal = string.IsNullOrEmpty(chId) && string.IsNullOrEmpty(msgId);
			if (isGlobal)
			{
				_isAllPausedBySender = true;
			}

			int pausedFileCount = 0;
			foreach (var f in _registeredFiles.Values)
			{
				if (!string.IsNullOrEmpty(chId) && !f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
				if (!string.IsNullOrEmpty(msgId) && !f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

				if (f.mIsExpired)
				{
					if (!isGlobal)
					{
						_raiseError(P2PErrorCode.FileExpired, f.mChId, f.mMsgId, null, null,
							$"Cannot pause expired file ('{f.mFileName}').");
					}
					continue;
				}

				f.mIsPausedBySender = true;
				_clearTransientEvent(f);
				pausedFileCount++;
			}

			int pausedSessionCount = 0;
			foreach (var kv in _activeSessions)
			{
				var s = kv.Value;
				if (s.mIsCancelled) continue;
				if (!string.IsNullOrEmpty(chId) && !s.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
				if (!string.IsNullOrEmpty(msgId) && !s.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

				if (s.mFileItem != null && s.mFileItem.mIsExpired)
				{
					_raiseError(P2PErrorCode.FileExpired, s.mChId, s.mMsgId, s.mPeerId, s.mPeerName,
						$"Cannot pause in-progress transfer for expired file ('{s.mFileItem.mFileName}'); it will continue to completion.");
					continue;
				}

				if (s.mIsPausedBySender) continue;

				s.mIsPausedBySender = true;
				pausedSessionCount++;

				_ = Task.Run(async () =>
				{
					try
					{
						await _sendSessionControlAsync(s, P2PCmd.Pause, s.mLastChunkIndex, "PAUSED_BY_SENDER", CancellationToken.None, P2PFrameFlags.SenderControl).ConfigureAwait(false);
					}
					catch { }
				});

				_log($"[Sender Pause] -> peer {s.mPeerName}({s.mPeerId}) | chID:'{s.mChId}', msgID:'{s.mMsgId}' sent pause notice (chunk {s.mLastChunkIndex}/{s.mFileItem?.mTotalChunks})");
				if (s.mFileItem != null)
				{
					_raiseProgress(s.mSessionKey, s.mFileItem, s.mPeerId, s.mPeerName, s.mLastChunkIndex, TransferStatus.PausedBySender, "PausedBySender.");
				}
			}

			string scopeText = isGlobal ? "all transfers" : $"chID:'{chId}', msgID:'{msgId}'";
			_log($"[Sender Pause Applied] Paused {scopeText} (registeredFiles:{pausedFileCount}, activeSessions:{pausedSessionCount}; new incoming requests will be held as PausedBySender).");

			if (pausedSessionCount == 0 && pausedFileCount > 0)
			{
				foreach (var f in _registeredFiles.Values)
				{
					if (!string.IsNullOrEmpty(chId) && !f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
					if (!string.IsNullOrEmpty(msgId) && !f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
					if (f.mIsPausedBySender) _raiseSenderFileStatusProgress(f);
				}
			}
		}

		// Resumes transfers paused by the sender
		public void ResumeTransfer(string chId = null, string msgId = null)
		{
			bool isGlobal = string.IsNullOrEmpty(chId) && string.IsNullOrEmpty(msgId);
			if (isGlobal)
			{
				_isAllPausedBySender = false;
			}

			int resumedFileCount = 0;
			foreach (var f in _registeredFiles.Values)
			{
				if (!string.IsNullOrEmpty(chId) && !f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
				if (!string.IsNullOrEmpty(msgId) && !f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
				if (f.mIsPausedBySender)
				{
					f.mIsPausedBySender = false;
					_clearTransientEvent(f);
					resumedFileCount++;
				}
			}

			int resumedSessionCount = 0;
			foreach (var kv in _activeSessions)
			{
				var s = kv.Value;
				if (s.mIsCancelled || !s.mIsPausedBySender) continue;
				if (!string.IsNullOrEmpty(chId) && !s.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
				if (!string.IsNullOrEmpty(msgId) && !s.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;

				if (s.mFileItem != null && s.mFileItem.mIsExpired)
				{
					s.mIsTerminatedByControl = true;
					string expMsg = $"Cannot resume transfer (expired) (chID:'{s.mChId}', msgID:'{s.mMsgId}', file:'{s.mFileItem.mFileName}').";
					_raiseError(P2PErrorCode.FileExpired, s.mChId, s.mMsgId, s.mPeerId, s.mPeerName, expMsg);
					_raiseProgress(s.mSessionKey, s.mFileItem, s.mPeerId, s.mPeerName, s.mLastChunkIndex, TransferStatus.Expired, expMsg, true, P2PErrorCode.FileExpired);
					_ = Task.Run(async () =>
					{
						try
						{
							await _sendSessionControlAsync(s, P2PCmd.Error, s.mLastChunkIndex, "EXPIRED:" + expMsg, CancellationToken.None).ConfigureAwait(false);
						}
						catch { }
						try { s.mCts?.Cancel(); } catch { }
					});
					continue;
				}

				resumedSessionCount++;
				_ = Task.Run(async () =>
				{
					try
					{
						await _sendSessionControlAsync(s, P2PCmd.Resume, s.mLastChunkIndex, "RESUMED_BY_SENDER", CancellationToken.None, P2PFrameFlags.SenderControl).ConfigureAwait(false);
					}
					catch { }
					finally
					{
						s.mIsPausedBySender = false;
					}
				});

				_log($"[Sender Resume] -> peer {s.mPeerName}({s.mPeerId}) | chID:'{s.mChId}', msgID:'{s.mMsgId}' sent resume notice");
				if (s.mFileItem != null)
				{
					TransferStatus nextStatus = s.mIsPausedByReceiver ? TransferStatus.Paused : TransferStatus.Transferring;
					string nextMsg = s.mIsPausedByReceiver ? "ResumedBySender (PausedByReceiver)" : "ResumedBySender";
					_raiseProgress(s.mSessionKey, s.mFileItem, s.mPeerId, s.mPeerName, s.mLastChunkIndex, nextStatus, nextMsg);
				}
			}

			if (resumedFileCount > 0 || resumedSessionCount > 0 || isGlobal)
			{
				string scopeText = isGlobal ? "all transfers" : $"chID:'{chId}', msgID:'{msgId}'";
				_log($"[Sender Pause Cleared] Resumed {scopeText} (registeredFiles:{resumedFileCount}, activeSessions:{resumedSessionCount}).");
				if (resumedSessionCount == 0 && resumedFileCount > 0)
				{
					foreach (var f in _registeredFiles.Values)
					{
						if (!string.IsNullOrEmpty(chId) && !f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
						if (!string.IsNullOrEmpty(msgId) && !f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
						_raiseSenderFileStatusProgress(f);
					}
				}
			}
			else
			{
				_log("[Sender Resume Notice] No files to resume.");
			}
		}

		// Cancels transfers
		public void CancelTransfer(string chId, string msgId, string peerId = null)
		{
			int cancelledFileCount = 0;
			if (string.IsNullOrEmpty(peerId))
			{
				foreach (var f in _registeredFiles.Values)
				{
					if ((string.IsNullOrEmpty(chId) || f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) &&
						(string.IsNullOrEmpty(msgId) || f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)))
					{
						f.mIsCancelledBySender = true;
						f.mIsPausedBySender = false;
						_clearTransientEvent(f);
						cancelledFileCount++;
					}
				}
			}

			int count = 0;
			foreach (var kv in _activeSessions)
			{
				var s = kv.Value;
				if ((string.IsNullOrEmpty(chId) || s.mChId == chId) &&
					(string.IsNullOrEmpty(msgId) || s.mMsgId == msgId) &&
					(string.IsNullOrEmpty(peerId) || s.mPeerId == peerId))
				{
					count++;
					s.mIsCancelled = true;
					try
					{
						_sendSessionControlAsync(s, P2PCmd.Cancel, s.mLastChunkIndex, "CancelledBySender", CancellationToken.None).Wait(150);
					}
					catch { }
					try { s.mCts?.Cancel(); } catch { }

					_log($"[Sender Cancel] chID='{s.mChId}', msgID='{s.mMsgId}', peer={s.mPeerName}({s.mPeerId}) transfer cancelled.");
					if (s.mFileItem != null)
					{
						_raiseProgress(s.mSessionKey, s.mFileItem, s.mPeerId, s.mPeerName, s.mLastChunkIndex, TransferStatus.Cancelled, "CancelledBySender");
					}
				}
			}

			if (count == 0 && cancelledFileCount > 0 && string.IsNullOrEmpty(peerId))
			{
				foreach (var f in _registeredFiles.Values)
				{
					if ((string.IsNullOrEmpty(chId) || f.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase)) &&
						(string.IsNullOrEmpty(msgId) || f.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase)))
					{
						_raiseSenderFileStatusProgress(f);
					}
				}
			}

			if (count == 0 && cancelledFileCount == 0)
			{
				_log($"[Sender Cancel] No file found for (chID:'{chId}', msgID:'{msgId}').");
			}
			else if (count == 0 && cancelledFileCount > 0)
			{
				_log($"[Sender Cancel] chID='{chId}', msgID='{msgId}' cancelled by sender.");
			}
		}

		// Get registered sender files
		public List<RegisteredFileItem> GetRegisteredFiles(string chId = null)
		{
			var query = _registeredFiles.Values.AsEnumerable();
			if (!string.IsNullOrWhiteSpace(chId))
			{
				query = query.Where(x => x.mChId == chId.Trim());
			}
			return query.OrderBy(x => x.mCreatedUtcTicks).ToList();
		}

		// Get per-receiver peer transfer status items
		public List<SenderTransferStatusItem> GetSenderTransferList(string chId = null, string msgId = null)
		{
			var query = _transferStatusMap.Values.AsEnumerable();
			if (!string.IsNullOrWhiteSpace(chId))
				query = query.Where(x => x.mChId == chId.Trim());
			if (!string.IsNullOrWhiteSpace(msgId))
				query = query.Where(x => x.mMsgId == msgId.Trim());

			return query.ToList();
		}

		// Get sender representative status
		public SenderFileStatusInfo GetSenderFileStatus(string chId, string msgId)
		{
			string cleanChId = string.IsNullOrWhiteSpace(chId) ? "" : chId.Trim();
			string cleanMsgId = (msgId ?? "").Trim();
			string key = BuildFileKey(cleanChId, cleanMsgId);

			if (!_registeredFiles.TryGetValue(key, out var fileItem))
			{
				return new SenderFileStatusInfo
				{
					mChId = cleanChId,
					mMsgId = cleanMsgId,
					mStatus = SenderFileStatus.Unregistered,
					mBaseStatus = SenderFileStatus.Unregistered,
					mStatusText = "Unregistered",
					mRemainingValidTimeText = "-"
				};
			}

			return _buildSenderFileStatusInfo(fileItem);
		}

		// Returns representative sender status
		public List<SenderFileStatusInfo> GetAllSenderFileStatuses(string chId = null)
		{
			return GetRegisteredFiles(chId).Select(_buildSenderFileStatusInfo).ToList();
		}

		public void Dispose()
		{
			StopServer();
		}
	}
}
