using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;

namespace P2PTransferLib
{
	public class WatchedFileItem
	{
		public string mWatchKey { get; set; }
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mFileName { get; set; }
		public string mFilePath { get; set; }
		public bool mIsExists { get; set; }
		public DateTime mRegisteredTime { get; set; }
	}

	public class P2PFileWatch : IDisposable
	{
		public static P2PFileWatch Instance { get; } = new P2PFileWatch();

		// Watched File Map (KEY: "{chId}_{msgId}_{normalizedFilePath}")
		private readonly ConcurrentDictionary<string, WatchedFileItem> _watchedFiles =
			new ConcurrentDictionary<string, WatchedFileItem>(StringComparer.OrdinalIgnoreCase);

		private readonly Timer  _pollTimer;
		private readonly object _checkLock = new object();
		private bool _enableLog = false;

		public event Action<string> OnLog;
		public event EventHandler<FileWatchEventArgs> OnFileMissing;
		public event EventHandler<FileWatchEventArgs> OnFileRestored;

		public P2PFileWatch(int period = 1000, bool enLog = false)
		{
			_enableLog = enLog;
			// Polling at every 1sec in background
			_pollTimer = new Timer(_ => _checkAllWatchedFiles(), null, 5000, period);
		}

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

		private static string _buildWatchKey(string chId, string msgId, string filePath)
		{
			string normPath = _normalizePath(filePath);
			return $"{(chId ?? "").Trim()}_{(msgId ?? "").Trim()}_{normPath}";
		}

		private void _checkAllWatchedFiles()
		{
			if (!Monitor.TryEnter(_checkLock)) return;
			try
			{
				foreach (var item in _watchedFiles.Values)
				{
					bool existsNow = File.Exists(item.mFilePath);

					// File existed previously and is now missing/moved
					if (item.mIsExists && !existsNow)
					{
						item.mIsExists = false;
						_raiseFileMissing(item);
					}
					// File was missing previously and is now restored/created
					else if (!item.mIsExists && existsNow)
					{
						item.mIsExists = true;
						_raiseFileRestored(item);
					}
				}
			}
			catch { }
			finally
			{
				Monitor.Exit(_checkLock);
			}
		}

		private void _raiseFileMissing(WatchedFileItem item)
		{
			string msg = $"[OnFileMissing] Deleted or moved. (chID:'{item.mChId}', msgID:'{item.mMsgId}', path:'{item.mFilePath}')";
			_log($"{msg}");

			OnFileMissing?.Invoke(this, new FileWatchEventArgs
			{
				mChId = item.mChId,
				mMsgId = item.mMsgId,
				mFileName = item.mFileName,
				mMissingFilePath = item.mFilePath,
				mStatus = TransferStatus.FileMissing,
				mMessage = msg
			});
		}

		private void _raiseFileRestored(WatchedFileItem item)
		{
			string msg = $"[OnFileRestored] Restored or created. (chID:'{item.mChId}', msgID:'{item.mMsgId}', path:'{item.mFilePath}')";
			_log($"{msg}");

			OnFileRestored?.Invoke(this, new FileWatchEventArgs
			{
				mChId = item.mChId,
				mMsgId = item.mMsgId,
				mFileName = item.mFileName,
				mMissingFilePath = item.mFilePath,
				mStatus = TransferStatus.Ready,
				mMessage = msg
			});
		}

		private void _log(string msg)
		{
			if (_enableLog)
			{
				OnLog?.Invoke($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
		public bool RegisterWatch(string chId, string msgId, string filePath)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId) || string.IsNullOrWhiteSpace(filePath))
			{
				_log("[Watch Register Failed]");
				return false;
			}

			string normPath = _normalizePath(filePath);
			string key = _buildWatchKey(chId, msgId, normPath);

			if (_watchedFiles.ContainsKey(key))
			{
				_log($"[Watch Duplicate Ignored]");
				return false;
			}

			bool currentlyExists = File.Exists(normPath);
			var item = new WatchedFileItem
			{
				mWatchKey = key,
				mChId = chId.Trim(),
				mMsgId = msgId.Trim(),
				mFileName = Path.GetFileName(normPath),
				mFilePath = normPath,
				mIsExists = currentlyExists,
				mRegisteredTime = DateTime.Now
			};

			if (!_watchedFiles.TryAdd(key, item))
			{
				return false;
			}

			_log($"[Registered] chID='{item.mChId}', msgID='{item.mMsgId}', file='{item.mFileName}' (exists:{currentlyExists}, totalWatched:{_watchedFiles.Count})");

			if (!currentlyExists)
			{
				_raiseFileMissing(item);
			}

			return true;
		}

		public bool UnregisterWatch(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return false;

			var targets = _watchedFiles.Values
				.Where(x => x.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase) &&
							x.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase))
				.ToList();

			int count = 0;
			foreach (var t in targets)
			{
				if (_watchedFiles.TryRemove(t.mWatchKey, out _))
				{
					count++;
					_log($"[Unregistered] chID='{t.mChId}', msgID='{t.mMsgId}', file='{t.mFileName}'");
				}
			}
			return (count > 0);
		}
		
		public void UnregisterAll()
		{
			_watchedFiles.Clear();
		}

		public List<WatchedFileItem> GetWatchedFileList(string chId = null, string msgId = null)
		{
			_checkAllWatchedFiles();
			var query = _watchedFiles.Values.AsEnumerable();
			if (!string.IsNullOrWhiteSpace(chId))
			{
				query = query.Where(x => x.mChId.Equals(chId.Trim(), StringComparison.OrdinalIgnoreCase));
			}
			if (!string.IsNullOrWhiteSpace(msgId))
			{
				query = query.Where(x => x.mMsgId.Equals(msgId.Trim(), StringComparison.OrdinalIgnoreCase));
			}
			return query.OrderBy(x => x.mRegisteredTime).ToList();
		}

		public void Dispose()
		{
			try { _pollTimer?.Dispose(); } catch { }
			UnregisterAll();
		}
	}
}
