using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;

namespace P2PTransferLib
{
	// Result model returned when attempting a limited concurrent download on P2PReceiver.
	public class P2PDownloadLimitResult
	{
		public bool mIsAllowed { get; set; }
		public bool mIsLimitExceeded { get; set; }
		public int mActiveCount { get; set; }
		public int mMaxConcurrent { get; set; }
		public string mMessage { get; set; }
		public P2PReceiverItem mItem { get; set; }
	}

	// Standalone concurrent download limiter for P2PReceiver (extension methods).
	// Leaves all existing P2PReceiver / P2PSenderNode methods untouched so callers can simply swap method names.
	// Default limit: 3 concurrent active downloads (no receiver waiting queue; immediately rejects and returns when full).
	public static class P2PReceiverLimitExtensions
	{
		private static readonly object _limitLock = new object();
		private static readonly ConditionalWeakTable<P2PReceiver, HashSet<string>> _pendingByReceiver = new ConditionalWeakTable<P2PReceiver, HashSet<string>>();

		// Default maximum concurrent active downloads on the receiver side (default: 3, 0 = unlimited).
		public static int DefaultMaxConcurrentDownloads { get; set; } = 3;

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private static string _buildTaskKey(string chId, string msgId)
		{
			return $"{(chId ?? "").Trim()}_{(msgId ?? "").Trim()}";
		}

		private static bool _isActivelyDownloadingStatus(TransferStatus status, bool includePaused)
		{
			if (status == TransferStatus.Connecting ||
				status == TransferStatus.WaitingQueue ||
				status == TransferStatus.Transferring ||
				status == TransferStatus.Merging)
			{
				return true;
			}

			if (includePaused && (status == TransferStatus.Paused || status == TransferStatus.PausedBySender))
			{
				return true;
			}

			return false;
		}

		private static HashSet<string> _getPendingSetLocked(P2PReceiver receiver)
		{
			if (!_pendingByReceiver.TryGetValue(receiver, out var set))
			{
				set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
				_pendingByReceiver.Add(receiver, set);
			}
			return set;
		}

		private static int _countOtherActiveLocked(P2PReceiver receiver, string excludeTaskKey, bool includePaused)
		{
			var activeKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
			var list = receiver.GetRegisteredReceiveList();
			foreach (var item in list)
			{
				if (item == null || string.IsNullOrEmpty(item.mTaskKey)) continue;
				if (!string.IsNullOrEmpty(excludeTaskKey) &&
					string.Equals(item.mTaskKey, excludeTaskKey, StringComparison.OrdinalIgnoreCase))
				{
					continue;
				}

				if (_isActivelyDownloadingStatus(item.mStatus, includePaused))
				{
					activeKeys.Add(item.mTaskKey);
				}
			}

			var pending = _getPendingSetLocked(receiver);
			foreach (var pendingKey in pending)
			{
				if (!string.IsNullOrEmpty(excludeTaskKey) &&
					string.Equals(pendingKey, excludeTaskKey, StringComparison.OrdinalIgnoreCase))
				{
					continue;
				}
				activeKeys.Add(pendingKey);
			}

			return activeKeys.Count;
		}

		private static int _resolveLimit(int maxConcurrent)
		{
			return maxConcurrent >= 0 ? maxConcurrent : DefaultMaxConcurrentDownloads;
		}

		private static string _buildLimitMessage(int activeCount, int maxLimit)
		{
			return $"최대 동시 수신 개수({maxLimit}개)에 도달했습니다 (현재 {activeCount}개 수신 중).";
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Status Query)
		// Returns the number of currently active downloads on this receiver (excludes Paused by default).
		public static int GetConcurrentDownloadCount(this P2PReceiver receiver, bool includePaused = false)
		{
			if (receiver == null) return 0;
			lock (_limitLock)
			{
				return _countOtherActiveLocked(receiver, excludeTaskKey: null, includePaused: includePaused);
			}
		}

		// Returns true if another download can be started within the concurrent limit.
		public static bool CanStartDownload(this P2PReceiver receiver, int maxConcurrent = -1, bool includePaused = false, string targetChId = null, string targetMsgId = null)
		{
			if (receiver == null) return false;
			int limit = _resolveLimit(maxConcurrent);
			if (limit <= 0) return true;

			string excludeKey = (!string.IsNullOrWhiteSpace(targetChId) && !string.IsNullOrWhiteSpace(targetMsgId))
				? _buildTaskKey(targetChId, targetMsgId)
				: null;

			lock (_limitLock)
			{
				return _countOtherActiveLocked(receiver, excludeKey, includePaused) < limit;
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Limited Start / Resume - Drop-in Replacements)
		// Drop-in replacement for StartDownloadAsync(chId, msgId, downloadFolder) with concurrent limit (default: 3).
		// Returns null immediately without connecting if the limit is reached.
		public static async Task<P2PReceiverItem> StartDownloadWithLimitAsync(
			this P2PReceiver receiver,
			string chId,
			string msgId,
			string downloadFolder = null,
			int maxConcurrent = -1,
			bool includePaused = false,
			Action<P2PDownloadLimitResult> onLimitExceeded = null)
		{
			var result = await TryStartDownloadWithLimitAsync(receiver, chId, msgId, downloadFolder, maxConcurrent, includePaused).ConfigureAwait(false);
			if (result.mIsLimitExceeded)
			{
				onLimitExceeded?.Invoke(result);
				return null;
			}
			return result.mItem;
		}

		// Drop-in replacement for StartDownloadAsync(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder) with concurrent limit (default: 3).
		// Returns null immediately without connecting if the limit is reached.
		public static async Task<P2PReceiverItem> StartDownloadWithLimitAsync(
			this P2PReceiver receiver,
			string serverIp,
			int serverPort,
			string peerId,
			string peerName,
			string chId,
			string msgId,
			string downloadFolder,
			int maxConcurrent = -1,
			bool includePaused = false,
			Action<P2PDownloadLimitResult> onLimitExceeded = null)
		{
			var result = await TryStartDownloadWithLimitAsync(
				receiver, serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, maxConcurrent, includePaused).ConfigureAwait(false);
			if (result.mIsLimitExceeded)
			{
				onLimitExceeded?.Invoke(result);
				return null;
			}
			return result.mItem;
		}

		// Detailed version for pre-registered receive item: returns P2PDownloadLimitResult with mIsLimitExceeded and message.
		public static async Task<P2PDownloadLimitResult> TryStartDownloadWithLimitAsync(
			this P2PReceiver receiver,
			string chId,
			string msgId,
			string downloadFolder = null,
			int maxConcurrent = -1,
			bool includePaused = false)
		{
			if (receiver == null) throw new ArgumentNullException(nameof(receiver));
			int limit = _resolveLimit(maxConcurrent);
			string key = _buildTaskKey(chId, msgId);

			lock (_limitLock)
			{
				int activeCount = _countOtherActiveLocked(receiver, key, includePaused);
				if (limit > 0 && activeCount >= limit)
				{
					return new P2PDownloadLimitResult
					{
						mIsAllowed = false,
						mIsLimitExceeded = true,
						mActiveCount = activeCount,
						mMaxConcurrent = limit,
						mMessage = _buildLimitMessage(activeCount, limit)
					};
				}
				_getPendingSetLocked(receiver).Add(key);
			}

			try
			{
				var item = await receiver.StartDownloadAsync(chId, msgId, downloadFolder).ConfigureAwait(false);
				int nowActive = receiver.GetConcurrentDownloadCount(includePaused);
				return new P2PDownloadLimitResult
				{
					mIsAllowed = item != null,
					mIsLimitExceeded = false,
					mActiveCount = nowActive,
					mMaxConcurrent = limit,
					mMessage = item != null ? "Started" : "Failed to start download.",
					mItem = item
				};
			}
			finally
			{
				lock (_limitLock)
				{
					_getPendingSetLocked(receiver).Remove(key);
				}
			}
		}

		// Detailed version for 7-parameter StartDownloadAsync: returns P2PDownloadLimitResult with mIsLimitExceeded and message.
		public static async Task<P2PDownloadLimitResult> TryStartDownloadWithLimitAsync(
			this P2PReceiver receiver,
			string serverIp,
			int serverPort,
			string peerId,
			string peerName,
			string chId,
			string msgId,
			string downloadFolder,
			int maxConcurrent = -1,
			bool includePaused = false)
		{
			if (receiver == null) throw new ArgumentNullException(nameof(receiver));
			int limit = _resolveLimit(maxConcurrent);
			string key = _buildTaskKey(chId, msgId);

			lock (_limitLock)
			{
				int activeCount = _countOtherActiveLocked(receiver, key, includePaused);
				if (limit > 0 && activeCount >= limit)
				{
					return new P2PDownloadLimitResult
					{
						mIsAllowed = false,
						mIsLimitExceeded = true,
						mActiveCount = activeCount,
						mMaxConcurrent = limit,
						mMessage = _buildLimitMessage(activeCount, limit)
					};
				}
				_getPendingSetLocked(receiver).Add(key);
			}

			try
			{
				var item = await receiver.StartDownloadAsync(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder).ConfigureAwait(false);
				int nowActive = receiver.GetConcurrentDownloadCount(includePaused);
				return new P2PDownloadLimitResult
				{
					mIsAllowed = item != null,
					mIsLimitExceeded = false,
					mActiveCount = nowActive,
					mMaxConcurrent = limit,
					mMessage = item != null ? "Started" : "Failed to start download.",
					mItem = item
				};
			}
			finally
			{
				lock (_limitLock)
				{
					_getPendingSetLocked(receiver).Remove(key);
				}
			}
		}

		// Limited replacement for P2PReceiver.ResumeDownload(chId, msgId, peerId):
		// Rejects and returns false if active downloads already reached the limit (default: 3).
		public static bool TryResumeDownloadWithLimit(
			this P2PReceiver receiver,
			string chId,
			string msgId,
			out string limitMessage,
			string peerId = null,
			int maxConcurrent = -1)
		{
			limitMessage = null;
			if (receiver == null) return false;

			int limit = _resolveLimit(maxConcurrent);
			string key = (!string.IsNullOrWhiteSpace(chId) && !string.IsNullOrWhiteSpace(msgId))
				? _buildTaskKey(chId, msgId)
				: null;

			lock (_limitLock)
			{
				int activeCount = _countOtherActiveLocked(receiver, key, includePaused: false);
				if (limit > 0 && activeCount >= limit)
				{
					limitMessage = _buildLimitMessage(activeCount, limit);
					return false;
				}
			}

			receiver.ResumeDownload(chId, msgId, peerId);
			return true;
		}

		// Limited replacement for P2PStateStore.ResumeReceiverAsync(receiver, chId, msgId, onExpired):
		// Checks receiver concurrent limit (default: 3) before reconnecting a restored paused item.
		public static async Task<P2PDownloadLimitResult> TryResumeReceiverWithLimitAsync(
			this P2PStateStore store,
			P2PReceiver receiver,
			string chId,
			string msgId,
			int maxConcurrent = -1,
			bool includePaused = false,
			Action<P2PReceiveStateRecord> onExpired = null)
		{
			if (store == null) throw new ArgumentNullException(nameof(store));
			if (receiver == null) throw new ArgumentNullException(nameof(receiver));

			int limit = _resolveLimit(maxConcurrent);
			string key = _buildTaskKey(chId, msgId);

			lock (_limitLock)
			{
				int activeCount = _countOtherActiveLocked(receiver, key, includePaused);
				if (limit > 0 && activeCount >= limit)
				{
					return new P2PDownloadLimitResult
					{
						mIsAllowed = false,
						mIsLimitExceeded = true,
						mActiveCount = activeCount,
						mMaxConcurrent = limit,
						mMessage = _buildLimitMessage(activeCount, limit)
					};
				}
				_getPendingSetLocked(receiver).Add(key);
			}

			try
			{
				var item = await store.ResumeReceiverAsync(receiver, chId, msgId, onExpired).ConfigureAwait(false);
				int nowActive = receiver.GetConcurrentDownloadCount(includePaused);
				return new P2PDownloadLimitResult
				{
					mIsAllowed = item != null && item.mIsConnected,
					mIsLimitExceeded = false,
					mActiveCount = nowActive,
					mMaxConcurrent = limit,
					mMessage = item != null ? item.mStatus.ToString() : "Not found.",
					mItem = item
				};
			}
			finally
			{
				lock (_limitLock)
				{
					_getPendingSetLocked(receiver).Remove(key);
				}
			}
		}
	}
}
