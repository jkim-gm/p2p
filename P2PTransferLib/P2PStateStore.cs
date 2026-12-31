using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.Serialization;
using System.Runtime.Serialization.Json;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace P2PTransferLib
{
	//--------------------------------------------------------------------------
	// PERSISTED STATE MODELS (Serialized to encrypted per-user LocalAppData file)
	//--------------------------------------------------------------------------

	[DataContract]
	public class P2PSendStateRecord
	{
		[DataMember(Order = 1)] public string mChId { get; set; }
		[DataMember(Order = 2)] public string mMsgId { get; set; }
		[DataMember(Order = 3)] public string mFileName { get; set; }
		[DataMember(Order = 4)] public string mLocalSourcePath { get; set; }
		[DataMember(Order = 5)] public long mFileSize { get; set; }
		[DataMember(Order = 6)] public int mChunkSize { get; set; }
		[DataMember(Order = 7)] public int mTotalChunks { get; set; }
		[DataMember(Order = 8)] public long mCreatedUtcTicks { get; set; }
		[DataMember(Order = 9)] public long mExpireUtcTicks { get; set; }
		[DataMember(Order = 10)] public int mStatusCode { get; set; }
		[DataMember(Order = 11)] public bool mIsPausedBySender { get; set; }
		[DataMember(Order = 12)] public long mUpdatedUtcTicks { get; set; }
		[DataMember(Order = 13)] public string mRegDate { get; set; } // UTC string from server/chat registration

		[IgnoreDataMember]
		public string mFileKey => P2PSenderNode.BuildFileKey(mChId, mMsgId);

		[IgnoreDataMember]
		public TransferStatus mStatus
		{
			get => (TransferStatus)mStatusCode;
			set => mStatusCode = (int)value;
		}

		[IgnoreDataMember]
		public DateTime mCreatedTimeUtc => mCreatedUtcTicks > 0 ? new DateTime(mCreatedUtcTicks, DateTimeKind.Utc) : DateTime.MinValue;

		[IgnoreDataMember]
		public DateTime mExpireTimeUtc => mExpireUtcTicks > 0 ? new DateTime(mExpireUtcTicks, DateTimeKind.Utc) : DateTime.MinValue;

		[IgnoreDataMember]
		public bool mIsExpired => mExpireUtcTicks > 0 && DateTime.UtcNow.Ticks > mExpireUtcTicks;

		public P2PSendStateRecord Clone()
		{
			return (P2PSendStateRecord)MemberwiseClone();
		}
	}

	[DataContract]
	public class P2PReceiveStateRecord
	{
		[DataMember(Order = 1)] public string mChId { get; set; }
		[DataMember(Order = 2)] public string mMsgId { get; set; }
		[DataMember(Order = 3)] public string mServerIp { get; set; }
		[DataMember(Order = 4)] public int mServerPort { get; set; }
		[DataMember(Order = 5)] public string mPeerId { get; set; }
		[DataMember(Order = 6)] public string mPeerName { get; set; }
		[DataMember(Order = 7)] public string mFileName { get; set; }
		[DataMember(Order = 8)] public string mDownloadFolder { get; set; }
		[DataMember(Order = 9)] public string mSavedFilePath { get; set; }
		[DataMember(Order = 10)] public string mPartFilePath { get; set; }
		[DataMember(Order = 11)] public long mFileSize { get; set; }
		[DataMember(Order = 12)] public int mChunkSize { get; set; }
		[DataMember(Order = 13)] public int mTotalChunks { get; set; }
		[DataMember(Order = 14)] public int mCurrentChunkIndex { get; set; }
		[DataMember(Order = 15)] public long mCreatedUtcTicks { get; set; }
		[DataMember(Order = 16)] public long mExpireUtcTicks { get; set; }
		[DataMember(Order = 17)] public int mStatusCode { get; set; }
		[DataMember(Order = 18)] public long mUpdatedUtcTicks { get; set; }
		[DataMember(Order = 19)] public string mRegDate { get; set; } // UTC string from server/chat registration

		[IgnoreDataMember]
		public string mTaskKey => P2PSenderNode.BuildFileKey(mChId, mMsgId);

		[IgnoreDataMember]
		public TransferStatus mStatus
		{
			get => (TransferStatus)mStatusCode;
			set => mStatusCode = (int)value;
		}

		[IgnoreDataMember]
		public DateTime mCreatedTimeUtc => mCreatedUtcTicks > 0 ? new DateTime(mCreatedUtcTicks, DateTimeKind.Utc) : DateTime.MinValue;

		[IgnoreDataMember]
		public DateTime mExpireTimeUtc => mExpireUtcTicks > 0 ? new DateTime(mExpireUtcTicks, DateTimeKind.Utc) : DateTime.MinValue;

		[IgnoreDataMember]
		public bool mIsExpired => mExpireUtcTicks > 0 && DateTime.UtcNow.Ticks > mExpireUtcTicks;

		public P2PReceiveStateRecord Clone()
		{
			return (P2PReceiveStateRecord)MemberwiseClone();
		}
	}

	[DataContract]
	internal class P2PUserStateDocument
	{
		[DataMember(Order = 1)] public int mVersion { get; set; } = 1;
		[DataMember(Order = 2)] public string mUserId { get; set; }
		[DataMember(Order = 3)] public long mSavedUtcTicks { get; set; }
		[DataMember(Order = 4)] public List<P2PSendStateRecord> mSendItems { get; set; } = new List<P2PSendStateRecord>();
		[DataMember(Order = 5)] public List<P2PReceiveStateRecord> mReceiveItems { get; set; } = new List<P2PReceiveStateRecord>();
	}

	public class P2PUserStateSnapshot
	{
		public string mUserId { get; set; }
		public DateTime mLoadedTimeUtc { get; set; }
		public List<P2PSendStateRecord> mSendItems { get; set; } = new List<P2PSendStateRecord>();
		public List<P2PReceiveStateRecord> mReceiveItems { get; set; } = new List<P2PReceiveStateRecord>();
	}

	public class P2PSenderRestoreResult
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mRegDate { get; set; }
		public string mFileName { get; set; }
		public string mLocalSourcePath { get; set; }
		public TransferStatus mPreviousStatus { get; set; }
		public TransferStatus mRestoredStatus { get; set; }
		public bool mIsRestored { get; set; }
		public bool mIsExpired { get; set; }
		public bool mNeedsServerExpiredUpdate { get; set; } // True when expired by mRegDate: notify Vert.x server, do not add to sender
		public string mReason { get; set; }
		public RegisteredFileItem mRegisteredItem { get; set; }
	}

	public class P2PReceiverRestoreResult
	{
		public string mChId { get; set; }
		public string mMsgId { get; set; }
		public string mRegDate { get; set; }
		public string mFileName { get; set; }
		public string mServerIp { get; set; }
		public int mServerPort { get; set; }
		public TransferStatus mPreviousStatus { get; set; }
		public TransferStatus mCurrentStatus { get; set; }
		public bool mIsRestored { get; set; }
		public bool mIsExpired { get; set; }
		public bool mNeedsServerExpiredUpdate { get; set; } // True when expired by mRegDate: notify Vert.x server, do not add to receiver
		public bool mResumeAttempted { get; set; }
		public bool mResumeConnected { get; set; }
		public bool mHasPartFile { get; set; }
		public long mPartSavedBytes { get; set; }
		public long mTotalBytes { get; set; }
		public int mPartSavedChunks { get; set; }
		public int mTotalChunks { get; set; }
		public double mPartSavedPercentage { get; set; }
		public string mPartFilePath { get; set; }
		public string mReason { get; set; }
		public P2PReceiverItem mReceiverItem { get; set; }
	}

	//--------------------------------------------------------------------------
	// ENCRYPTED PER-USER LOCAL STATE STORE & SHUTDOWN RECOVERY MANAGER
	// - Stores per-user Send/Receive state under %LocalAppData%\<appFolder>\P2PState\
	// - File encryption: AES-256-CBC + HMAC-SHA256 (Encrypt-then-MAC), atomic write (.tmp + .bak)
	// - Receiver policy:
	//     * Ready is NOT stored
	//     * Active/Paused/Disconnected are stored; Completed/Cancelled/Expired are removed
	//     * On restart: checks mRegDate expiration (not added if expired -> notify Vert.x)
	//       and checks .part progress -> restores as Paused with saved percentage (resumes only when user clicks Resume)
	// - Sender policy:
	//     * Active/Ready/Paused are stored; Completed/Cancelled/Expired are removed
	//     * On restart: checks mRegDate expiration (not added if expired -> notify Vert.x)
	//       and restores valid items as Ready so receivers can reconnect
	//--------------------------------------------------------------------------
	public class P2PStateStore : IDisposable
	{
		private static readonly byte[] _fileMagic = { 0x50, 0x32, 0x50, 0x53 }; // "P2PS"
		private const byte _fileFormatVersion = 0x01;
		private const int _ivSize = 16;
		private const int _hmacSize = 32;
		private const int _defaultChunkSize = 64 * 1024;
		private static readonly byte[] _kdfSalt = Encoding.UTF8.GetBytes("P2PTransferLib.StateStore.Salt.v1");

		private static readonly string[] _utcDateFormats =
		{
			"yyyy-MM-ddTHH:mm:ss.fffffffZ",
			"yyyy-MM-ddTHH:mm:ss.fffZ",
			"yyyy-MM-ddTHH:mm:ssZ",
			"yyyy-MM-ddTHH:mm:ss.fffffff",
			"yyyy-MM-ddTHH:mm:ss.fff",
			"yyyy-MM-ddTHH:mm:ss",
			"yyyy-MM-dd HH:mm:ss.fffffff",
			"yyyy-MM-dd HH:mm:ss.fff",
			"yyyy-MM-dd HH:mm:ss",
			"yyyy/MM/dd HH:mm:ss.fff",
			"yyyy/MM/dd HH:mm:ss",
			"yyyyMMddHHmmssfff",
			"yyyyMMddHHmmss"
		};

		// Optional reflection cache to automatically read mRegDate if the host project added it to RegisteredFileItem / P2PReceiverItem
		private static readonly object _regDatePropCacheLock = new object();
		private static readonly Dictionary<Type, PropertyInfo> _regDatePropCache = new Dictionary<Type, PropertyInfo>();

		private readonly object _syncLock = new object();
		private readonly Dictionary<string, P2PSendStateRecord> _sendMap = new Dictionary<string, P2PSendStateRecord>(StringComparer.OrdinalIgnoreCase);
		private readonly Dictionary<string, P2PReceiveStateRecord> _receiveMap = new Dictionary<string, P2PReceiveStateRecord>(StringComparer.OrdinalIgnoreCase);

		private string _userId;
		private string _stateFilePath;
		private string _backupFilePath;
		private byte[] _aesKey;
		private byte[] _hmacKey;
		private bool _isInitialized;

		private P2PSenderNode _attachedSender;
		private P2PReceiver _attachedReceiver;

		public static P2PStateStore Instance { get; } = new P2PStateStore();

		public bool EnableLog { get; set; }
		public TimeSpan ValidDuration { get; set; } = TimeSpan.FromMinutes(30);
		public string CurrentUserId => _userId;
		public string StateFilePath => _stateFilePath;
		public bool IsInitialized => _isInitialized;

		public event Action<string> OnLog;

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private void _log(string msg)
		{
			if (EnableLog)
			{
				OnLog?.Invoke($"[{DateTime.Now:HH:mm:ss.fff}] [StateStore] {msg}");
			}
		}

		private static string _buildKey(string chId, string msgId)
		{
			return P2PSenderNode.BuildFileKey(chId, msgId);
		}

		private static string _tryReadRegDateProperty(object obj)
		{
			if (obj == null) return null;
			Type t = obj.GetType();
			PropertyInfo prop;
			lock (_regDatePropCacheLock)
			{
				if (!_regDatePropCache.TryGetValue(t, out prop))
				{
					prop = t.GetProperty("mRegDate", BindingFlags.Public | BindingFlags.Instance);
					if (prop != null && prop.PropertyType != typeof(string))
					{
						prop = null;
					}
					_regDatePropCache[t] = prop;
				}
			}

			if (prop == null) return null;
			try
			{
				return prop.GetValue(obj, null) as string;
			}
			catch
			{
				return null;
			}
		}

		private static void _tryWriteRegDateProperty(object obj, string regDateUtc)
		{
			if (obj == null || string.IsNullOrWhiteSpace(regDateUtc)) return;
			Type t = obj.GetType();
			PropertyInfo prop;
			lock (_regDatePropCacheLock)
			{
				if (!_regDatePropCache.TryGetValue(t, out prop))
				{
					prop = t.GetProperty("mRegDate", BindingFlags.Public | BindingFlags.Instance);
					if (prop != null && prop.PropertyType != typeof(string))
					{
						prop = null;
					}
					_regDatePropCache[t] = prop;
				}
			}

			if (prop == null || !prop.CanWrite) return;
			try
			{
				prop.SetValue(obj, regDateUtc, null);
			}
			catch { }
		}

		private bool _evaluateExpiration(string regDateUtc, long expireUtcTicks, out DateTime regUtc, out DateTime expireUtc)
		{
			regUtc = DateTime.MinValue;
			expireUtc = DateTime.MinValue;

			// 1. Prioritize authoritative mRegDate (UTC string) + ValidDuration
			if (TryParseUtcRegDate(regDateUtc, out DateTime parsedRegUtc))
			{
				regUtc = parsedRegUtc;
				expireUtc = parsedRegUtc.Add(ValidDuration);
				return DateTime.UtcNow > expireUtc;
			}

			// 2. Fallback to stored expireUtcTicks
			if (expireUtcTicks > 0)
			{
				expireUtc = new DateTime(expireUtcTicks, DateTimeKind.Utc);
				return DateTime.UtcNow > expireUtc;
			}

			return false;
		}

		private static string _getMachineUserBinding()
		{
			string sid = null;
			try
			{
				using (var identity = WindowsIdentity.GetCurrent())
				{
					sid = identity?.User?.Value;
				}
			}
			catch { }

			if (string.IsNullOrEmpty(sid))
			{
				sid = (Environment.UserDomainName ?? "") + "\\" + (Environment.UserName ?? "");
			}

			return sid + "@" + (Environment.MachineName ?? "LOCAL");
		}

		private static string _buildSafeUserFileName(string userId)
		{
			string normalized = (userId ?? "default").Trim();
			var sb = new StringBuilder();
			for (int i = 0; i < normalized.Length && sb.Length < 24; i++)
			{
				char c = normalized[i];
				if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_')
				{
					sb.Append(c);
				}
				else
				{
					sb.Append('_');
				}
			}

			string hashHex;
			using (var sha = SHA256.Create())
			{
				byte[] hash = sha.ComputeHash(Encoding.UTF8.GetBytes(normalized.ToLowerInvariant()));
				hashHex = BitConverter.ToString(hash, 0, 6).Replace("-", "").ToLowerInvariant();
			}

			string prefix = sb.Length > 0 ? sb.ToString() : "user";
			return $"p2p_state_{prefix}_{hashHex}.dat";
		}

		private static void _deriveKeys(string userId, string customSecret, out byte[] aesKey, out byte[] hmacKey)
		{
			string password = $"P2PState_v1|{_getMachineUserBinding()}|{(userId ?? "").Trim().ToLowerInvariant()}|{customSecret ?? ""}";
			using (var kdf = new Rfc2898DeriveBytes(password, _kdfSalt, 10000))
			{
				aesKey = kdf.GetBytes(32);
				hmacKey = kdf.GetBytes(32);
			}
		}

		private static byte[] _serializeDocument(P2PUserStateDocument doc)
		{
			var serializer = new DataContractJsonSerializer(typeof(P2PUserStateDocument));
			using (var ms = new MemoryStream())
			{
				serializer.WriteObject(ms, doc);
				return ms.ToArray();
			}
		}

		private static P2PUserStateDocument _deserializeDocument(byte[] jsonBytes)
		{
			if (jsonBytes == null || jsonBytes.Length == 0)
				return null;

			var serializer = new DataContractJsonSerializer(typeof(P2PUserStateDocument));
			using (var ms = new MemoryStream(jsonBytes))
			{
				return (P2PUserStateDocument)serializer.ReadObject(ms);
			}
		}

		private static bool _fixedTimeEquals(byte[] a, int offsetA, byte[] b, int length)
		{
			if (a == null || b == null || a.Length < offsetA + length || b.Length < length)
				return false;

			int diff = 0;
			for (int i = 0; i < length; i++)
			{
				diff |= a[offsetA + i] ^ b[i];
			}
			return diff == 0;
		}

		private byte[] _encryptBytes(byte[] plainBytes)
		{
			byte[] iv = new byte[_ivSize];
			using (var rng = new RNGCryptoServiceProvider())
			{
				rng.GetBytes(iv);
			}

			byte[] cipherBytes;
			using (var aes = new AesCryptoServiceProvider
			{
				KeySize = 256,
				Key = _aesKey,
				IV = iv,
				Mode = CipherMode.CBC,
				Padding = PaddingMode.PKCS7
			})
			using (var encryptor = aes.CreateEncryptor())
			{
				cipherBytes = encryptor.TransformFinalBlock(plainBytes, 0, plainBytes.Length);
			}

			int headerLen = _fileMagic.Length + 1 + _ivSize;
			byte[] macInput = new byte[headerLen + cipherBytes.Length];
			Buffer.BlockCopy(_fileMagic, 0, macInput, 0, _fileMagic.Length);
			macInput[_fileMagic.Length] = _fileFormatVersion;
			Buffer.BlockCopy(iv, 0, macInput, _fileMagic.Length + 1, _ivSize);
			Buffer.BlockCopy(cipherBytes, 0, macInput, headerLen, cipherBytes.Length);

			byte[] tag;
			using (var hmac = new HMACSHA256(_hmacKey))
			{
				tag = hmac.ComputeHash(macInput);
			}

			byte[] output = new byte[headerLen + _hmacSize + cipherBytes.Length];
			Buffer.BlockCopy(macInput, 0, output, 0, headerLen);
			Buffer.BlockCopy(tag, 0, output, headerLen, _hmacSize);
			Buffer.BlockCopy(cipherBytes, 0, output, headerLen + _hmacSize, cipherBytes.Length);
			return output;
		}

		private byte[] _decryptBytes(byte[] encryptedBytes)
		{
			int headerLen = _fileMagic.Length + 1 + _ivSize;
			int minLen = headerLen + _hmacSize + 16;
			if (encryptedBytes == null || encryptedBytes.Length < minLen)
				throw new InvalidDataException("Encrypted state file is truncated.");

			for (int i = 0; i < _fileMagic.Length; i++)
			{
				if (encryptedBytes[i] != _fileMagic[i])
					throw new InvalidDataException("Invalid state file header magic.");
			}

			if (encryptedBytes[_fileMagic.Length] != _fileFormatVersion)
				throw new InvalidDataException($"Unsupported state file version ({encryptedBytes[_fileMagic.Length]}).");

			byte[] iv = new byte[_ivSize];
			Buffer.BlockCopy(encryptedBytes, _fileMagic.Length + 1, iv, 0, _ivSize);

			int cipherOffset = headerLen + _hmacSize;
			int cipherLen = encryptedBytes.Length - cipherOffset;

			byte[] macInput = new byte[headerLen + cipherLen];
			Buffer.BlockCopy(encryptedBytes, 0, macInput, 0, headerLen);
			Buffer.BlockCopy(encryptedBytes, cipherOffset, macInput, headerLen, cipherLen);

			byte[] expectedTag;
			using (var hmac = new HMACSHA256(_hmacKey))
			{
				expectedTag = hmac.ComputeHash(macInput);
			}

			if (!_fixedTimeEquals(encryptedBytes, headerLen, expectedTag, _hmacSize))
				throw new CryptographicException("State file HMAC verification failed (corrupted or wrong user/machine key).");

			using (var aes = new AesCryptoServiceProvider
			{
				KeySize = 256,
				Key = _aesKey,
				IV = iv,
				Mode = CipherMode.CBC,
				Padding = PaddingMode.PKCS7
			})
			using (var decryptor = aes.CreateDecryptor())
			{
				return decryptor.TransformFinalBlock(encryptedBytes, cipherOffset, cipherLen);
			}
		}

		private bool _tryReadDocumentFromFile(string path, out P2PUserStateDocument doc)
		{
			doc = null;
			if (string.IsNullOrEmpty(path) || !File.Exists(path))
				return false;

			try
			{
				byte[] raw = File.ReadAllBytes(path);
				byte[] plain = _decryptBytes(raw);
				doc = _deserializeDocument(plain);
				return doc != null;
			}
			catch (Exception ex)
			{
				_log($"Failed to read state file '{path}': {ex.Message}");
				return false;
			}
		}

		private bool _saveLocked()
		{
			if (!_isInitialized || string.IsNullOrEmpty(_stateFilePath))
				return false;

			try
			{
				string dir = Path.GetDirectoryName(_stateFilePath);
				if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
				{
					Directory.CreateDirectory(dir);
				}

				var doc = new P2PUserStateDocument
				{
					mVersion = 1,
					mUserId = _userId,
					mSavedUtcTicks = DateTime.UtcNow.Ticks,
					mSendItems = _sendMap.Values.OrderBy(x => x.mCreatedUtcTicks).ToList(),
					mReceiveItems = _receiveMap.Values.OrderBy(x => x.mCreatedUtcTicks).ToList()
				};

				byte[] plainJson = _serializeDocument(doc);
				byte[] encrypted = _encryptBytes(plainJson);

				string tmpPath = _stateFilePath + ".tmp";
				using (var fs = new FileStream(tmpPath, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
				{
					fs.Write(encrypted, 0, encrypted.Length);
					fs.Flush(true);
				}

				if (File.Exists(_stateFilePath))
				{
					try
					{
						File.Replace(tmpPath, _stateFilePath, _backupFilePath, ignoreMetadataErrors: true);
					}
					catch
					{
						try { if (File.Exists(_backupFilePath)) File.Delete(_backupFilePath); } catch { }
						try { File.Copy(_stateFilePath, _backupFilePath, overwrite: true); } catch { }
						File.Delete(_stateFilePath);
						File.Move(tmpPath, _stateFilePath);
					}
				}
				else
				{
					File.Move(tmpPath, _stateFilePath);
				}

				return true;
			}
			catch (Exception ex)
			{
				_log($"Failed to save state file '{_stateFilePath}': {ex.Message}");
				return false;
			}
		}

		// Receiver persistence rule:
		// - Ready: ignored (do NOT save)
		// - Connecting / WaitingQueue / Transferring / Merging / Paused / PausedBySender / Disconnected / Error: save/update
		// - Completed / Cancelled / CancelledBySender / Expired / FileMissing: delete
		private static int _classifyReceiveStatus(TransferStatus status)
		{
			switch (status)
			{
				case TransferStatus.Ready:
					return 0; // Ignore (do not persist)

				case TransferStatus.Connecting:
				case TransferStatus.WaitingQueue:
				case TransferStatus.Transferring:
				case TransferStatus.Merging:
				case TransferStatus.Paused:
				case TransferStatus.PausedBySender:
				case TransferStatus.Disconnected:
				case TransferStatus.Error:
					return 1; // Upsert

				case TransferStatus.Completed:
				case TransferStatus.Cancelled:
				case TransferStatus.CancelledBySender:
				case TransferStatus.Expired:
				case TransferStatus.FileMissing:
				default:
					return -1; // Delete
			}
		}

		// Sender persistence rule:
		// - Ready / Connecting / WaitingQueue / Transferring / Merging / Paused / PausedBySender / Disconnected: save/update
		// - Completed / Cancelled / CancelledBySender / Expired / FileMissing: delete
		private static int _classifySendStatus(TransferStatus status)
		{
			switch (status)
			{
				case TransferStatus.Ready:
				case TransferStatus.Connecting:
				case TransferStatus.WaitingQueue:
				case TransferStatus.Transferring:
				case TransferStatus.Merging:
				case TransferStatus.Paused:
				case TransferStatus.PausedBySender:
				case TransferStatus.Disconnected:
					return 1; // Upsert

				case TransferStatus.Completed:
				case TransferStatus.Cancelled:
				case TransferStatus.CancelledBySender:
				case TransferStatus.Expired:
				case TransferStatus.FileMissing:
				case TransferStatus.Error:
				default:
					return -1; // Delete
			}
		}

		private static bool _isMeaningfulReceiveChange(P2PReceiveStateRecord oldRec, P2PReceiveStateRecord newRec)
		{
			if (oldRec == null) return true;
			if (oldRec.mStatusCode != newRec.mStatusCode) return true;
			if (!string.Equals(oldRec.mRegDate, newRec.mRegDate, StringComparison.OrdinalIgnoreCase)) return true;
			if (!string.Equals(oldRec.mServerIp, newRec.mServerIp, StringComparison.OrdinalIgnoreCase)) return true;
			if (oldRec.mServerPort != newRec.mServerPort) return true;
			if (!string.Equals(oldRec.mFileName, newRec.mFileName, StringComparison.OrdinalIgnoreCase)) return true;
			if (!string.Equals(oldRec.mDownloadFolder, newRec.mDownloadFolder, StringComparison.OrdinalIgnoreCase)) return true;
			if (!string.Equals(oldRec.mSavedFilePath, newRec.mSavedFilePath, StringComparison.OrdinalIgnoreCase)) return true;
			if (!string.Equals(oldRec.mPartFilePath, newRec.mPartFilePath, StringComparison.OrdinalIgnoreCase)) return true;
			if (oldRec.mFileSize != newRec.mFileSize) return true;
			if (oldRec.mTotalChunks != newRec.mTotalChunks) return true;
			if (oldRec.mExpireUtcTicks != newRec.mExpireUtcTicks) return true;
			return false;
		}

		private static bool _isMeaningfulSendChange(P2PSendStateRecord oldRec, P2PSendStateRecord newRec)
		{
			if (oldRec == null) return true;
			if (oldRec.mStatusCode != newRec.mStatusCode) return true;
			if (oldRec.mIsPausedBySender != newRec.mIsPausedBySender) return true;
			if (!string.Equals(oldRec.mRegDate, newRec.mRegDate, StringComparison.OrdinalIgnoreCase)) return true;
			if (!string.Equals(oldRec.mLocalSourcePath, newRec.mLocalSourcePath, StringComparison.OrdinalIgnoreCase)) return true;
			if (oldRec.mFileSize != newRec.mFileSize) return true;
			if (oldRec.mExpireUtcTicks != newRec.mExpireUtcTicks) return true;
			return false;
		}

		private P2PReceiveStateRecord _fromReceiverItem(P2PReceiverItem item, string regDateUtc = null)
		{
			string resolvedRegDate = !string.IsNullOrWhiteSpace(regDateUtc)
				? regDateUtc.Trim()
				: _tryReadRegDateProperty(item);

			long createdUtc = item.mStartedTime > DateTime.MinValue
				? item.mStartedTime.ToUniversalTime().Ticks
				: DateTime.UtcNow.Ticks;
			long expireUtc = item.mExpireTimeUtc > DateTime.MinValue
				? item.mExpireTimeUtc.ToUniversalTime().Ticks
				: 0;

			if (TryParseUtcRegDate(resolvedRegDate, out DateTime parsedRegUtc))
			{
				createdUtc = parsedRegUtc.Ticks;
				expireUtc = parsedRegUtc.Add(ValidDuration).Ticks;
			}

			return new P2PReceiveStateRecord
			{
				mChId = (item.mChId ?? "").Trim(),
				mMsgId = (item.mMsgId ?? "").Trim(),
				mServerIp = (item.mServerIp ?? "").Trim(),
				mServerPort = item.mServerPort,
				mPeerId = (item.mPeerId ?? "").Trim(),
				mPeerName = (item.mPeerName ?? "").Trim(),
				mFileName = item.mFileName,
				mDownloadFolder = item.mDownloadFolder,
				mSavedFilePath = item.mSavedFilePath,
				mPartFilePath = item.mPartFilePath,
				mFileSize = item.mFileSize,
				mChunkSize = _defaultChunkSize,
				mTotalChunks = item.mTotalChunks,
				mCurrentChunkIndex = item.mCurrentChunkIndex,
				mCreatedUtcTicks = createdUtc,
				mExpireUtcTicks = expireUtc,
				mStatus = item.mStatus,
				mUpdatedUtcTicks = DateTime.UtcNow.Ticks,
				mRegDate = resolvedRegDate
			};
		}

		private P2PSendStateRecord _fromRegisteredFile(RegisteredFileItem item, string regDateUtc = null, TransferStatus? overrideStatus = null)
		{
			string resolvedRegDate = !string.IsNullOrWhiteSpace(regDateUtc)
				? regDateUtc.Trim()
				: _tryReadRegDateProperty(item);

			long createdUtc = item.mCreatedUtcTicks;
			long expireUtc = item.mExpireUtcTicks;
			if (TryParseUtcRegDate(resolvedRegDate, out DateTime parsedRegUtc))
			{
				createdUtc = parsedRegUtc.Ticks;
				expireUtc = parsedRegUtc.Add(ValidDuration).Ticks;
			}

			TransferStatus st = overrideStatus ?? item.mStatus;
			return new P2PSendStateRecord
			{
				mChId = (item.mChId ?? "").Trim(),
				mMsgId = (item.mMsgId ?? "").Trim(),
				mFileName = item.mFileName,
				mLocalSourcePath = item.mLocalSourcePath,
				mFileSize = item.mFileSize,
				mChunkSize = item.mChunkSize > 0 ? item.mChunkSize : _defaultChunkSize,
				mTotalChunks = item.mTotalChunks,
				mCreatedUtcTicks = createdUtc,
				mExpireUtcTicks = expireUtc,
				mStatus = st,
				mIsPausedBySender = item.mIsPausedBySender,
				mUpdatedUtcTicks = DateTime.UtcNow.Ticks,
				mRegDate = resolvedRegDate
			};
		}

		private static bool _inspectPartFile(
			P2PReceiveStateRecord rec,
			bool checkPartTimestamp,
			out bool isAlreadyCompleted,
			out bool hasValidPart,
			out string resolvedPartPath,
			out string resolvedFinalPath,
			out long savedBytes,
			out int savedChunks,
			out int totalChunks,
			out double savedPercentage,
			out string note)
		{
			isAlreadyCompleted = false;
			hasValidPart = false;
			resolvedPartPath = rec.mPartFilePath;
			resolvedFinalPath = rec.mSavedFilePath;
			savedBytes = 0;
			savedChunks = 0;
			int chunkSize = rec.mChunkSize > 0 ? rec.mChunkSize : _defaultChunkSize;
			totalChunks = rec.mTotalChunks > 0
				? rec.mTotalChunks
				: (rec.mFileSize > 0 ? Math.Max(1, (int)((rec.mFileSize + chunkSize - 1) / chunkSize)) : 0);
			savedPercentage = 0.0;
			note = null;

			if (string.IsNullOrEmpty(resolvedFinalPath) &&
				!string.IsNullOrEmpty(rec.mDownloadFolder) &&
				!string.IsNullOrEmpty(rec.mFileName))
			{
				resolvedFinalPath = Path.Combine(rec.mDownloadFolder, rec.mFileName);
			}

			if (string.IsNullOrEmpty(resolvedPartPath) && !string.IsNullOrEmpty(resolvedFinalPath))
			{
				resolvedPartPath = resolvedFinalPath + ".part";
			}

			// Baseline registration time: prioritize mRegDate (UTC), fallback to mCreatedUtcTicks
			DateTime baselineUtc = DateTime.MinValue;
			if (TryParseUtcRegDate(rec.mRegDate, out DateTime parsedRegUtc))
			{
				baselineUtc = parsedRegUtc;
			}
			else if (rec.mCreatedUtcTicks > 0)
			{
				baselineUtc = new DateTime(rec.mCreatedUtcTicks, DateTimeKind.Utc);
			}

			// 1. Check .part file first
			if (!string.IsNullOrEmpty(resolvedPartPath) && File.Exists(resolvedPartPath))
			{
				try
				{
					var fi = new FileInfo(resolvedPartPath);
					if (checkPartTimestamp && baselineUtc > DateTime.MinValue)
					{
						// Allow 2s filesystem timestamp tolerance
						DateTime minAllowedUtc = baselineUtc.AddSeconds(-2);
						if (fi.LastWriteTimeUtc < minAllowedUtc)
						{
							note = "Existing .part file is older than mRegDate/registration time (ignored).";
							resolvedPartPath = null;
							return true;
						}
					}

					long len = fi.Length;
					if (len > 0)
					{
						if (rec.mFileSize > 0 && len >= rec.mFileSize && totalChunks > 0)
						{
							savedChunks = totalChunks;
						}
						else
						{
							int chunks = (int)(len / chunkSize);
							savedChunks = (totalChunks > 0 && chunks > totalChunks) ? 0 : Math.Max(0, chunks);
						}

						savedBytes = rec.mFileSize > 0
							? Math.Min(rec.mFileSize, (long)savedChunks * chunkSize)
							: len;
						savedPercentage = rec.mFileSize > 0
							? Math.Min(100.0, savedBytes * 100.0 / rec.mFileSize)
							: (totalChunks > 0 ? Math.Min(100.0, savedChunks * 100.0 / totalChunks) : 0.0);

						hasValidPart = true;
						note = $"Found .part ({savedPercentage:0.0}%, {savedChunks}/{totalChunks} chunks)";
						return true;
					}
				}
				catch (Exception ex)
				{
					note = $"Failed to inspect .part file: {ex.Message}";
				}
			}

			// 2. If .part is gone, check if the final file was already completely merged right before shutdown
			if (!string.IsNullOrEmpty(resolvedFinalPath) && File.Exists(resolvedFinalPath) && rec.mFileSize > 0)
			{
				try
				{
					var finalFi = new FileInfo(resolvedFinalPath);
					if (finalFi.Length == rec.mFileSize)
					{
						bool timeOk = true;
						if (checkPartTimestamp && baselineUtc > DateTime.MinValue)
						{
							DateTime minAllowedUtc = baselineUtc.AddSeconds(-2);
							timeOk = finalFi.LastWriteTimeUtc >= minAllowedUtc;
						}

						if (timeOk)
						{
							isAlreadyCompleted = true;
							savedBytes = rec.mFileSize;
							savedChunks = totalChunks;
							savedPercentage = 100.0;
							note = "Final file already exists with matching size (completed before shutdown).";
							return true;
						}
					}
				}
				catch { }
			}

			note = "No .part file found (will start from chunk 0 on resume).";
			return true;
		}

		private void _onSenderProgress(object sender, TransferProgressEventArgs e)
		{
			if (!_isInitialized || e == null || _attachedSender == null) return;
			if (string.IsNullOrWhiteSpace(e.mChId) || string.IsNullOrWhiteSpace(e.mMsgId)) return;

			if (e.mSenderBaseStatus == SenderFileStatus.CancelledBySender ||
				e.mSenderBaseStatus == SenderFileStatus.Expired ||
				e.mSenderBaseStatus == SenderFileStatus.FileMissing)
			{
				RemoveSendState(e.mChId, e.mMsgId);
				return;
			}

			var files = _attachedSender.GetRegisteredFiles(e.mChId);
			var match = files.FirstOrDefault(x => string.Equals(x.mMsgId, e.mMsgId, StringComparison.OrdinalIgnoreCase));
			if (match != null)
			{
				TransferStatus effectiveStatus = e.mActiveTransferringCount > 0
					? TransferStatus.Transferring
					: match.mStatus;
				UpdateSendState(match, regDateUtc: null, overrideStatus: effectiveStatus);
			}
		}

		private void _onReceiverProgress(object sender, TransferProgressEventArgs e)
		{
			if (!_isInitialized || e == null || _attachedReceiver == null) return;
			if (string.IsNullOrWhiteSpace(e.mChId) || string.IsNullOrWhiteSpace(e.mMsgId)) return;

			var list = _attachedReceiver.GetRegisteredReceiveList(e.mChId);
			var item = list.FirstOrDefault(x => string.Equals(x.mMsgId, e.mMsgId, StringComparison.OrdinalIgnoreCase));
			if (item != null)
			{
				UpdateReceiveState(item);
			}
			else if (_classifyReceiveStatus(e.mStatus) < 0)
			{
				RemoveReceiveState(e.mChId, e.mMsgId);
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (UTC mRegDate Helpers)
		// Parses mRegDate (UTC string) in ISO-8601, "yyyy-MM-dd HH:mm:ss", compact, or Unix epoch formats into UTC DateTime.
		public static bool TryParseUtcRegDate(string regDateUtc, out DateTime utcTime)
		{
			utcTime = DateTime.MinValue;
			if (string.IsNullOrWhiteSpace(regDateUtc))
				return false;

			string raw = regDateUtc.Trim();

			// Unix timestamp string (seconds or milliseconds)
			if (raw.All(char.IsDigit) && (raw.Length == 10 || raw.Length == 13))
			{
				if (long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long epochVal))
				{
					var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
					utcTime = raw.Length == 13 ? epoch.AddMilliseconds(epochVal) : epoch.AddSeconds(epochVal);
					return true;
				}
			}

			if (DateTime.TryParseExact(
				raw,
				_utcDateFormats,
				CultureInfo.InvariantCulture,
				DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
				out DateTime exactUtc))
			{
				utcTime = DateTime.SpecifyKind(exactUtc, DateTimeKind.Utc);
				return true;
			}

			if (DateTimeOffset.TryParse(
				raw,
				CultureInfo.InvariantCulture,
				DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
				out DateTimeOffset dto))
			{
				utcTime = dto.UtcDateTime;
				return true;
			}

			return false;
		}

		public static string FormatUtcRegDate(DateTime utcTime)
		{
			DateTime u = utcTime.Kind == DateTimeKind.Utc ? utcTime : utcTime.ToUniversalTime();
			return u.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture);
		}

		// Checks whether an item has expired based on mRegDate (UTC string) + ValidDuration (fallback: expireUtcTicks).
		public bool IsExpiredByRegDate(string regDateUtc, long expireUtcTicks = 0)
		{
			return _evaluateExpiration(regDateUtc, expireUtcTicks, out _, out _);
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Lifecycle & Initialization)
		// Initializes per-user encrypted storage under %LocalAppData%\<appFolderName>\P2PState\ and loads saved state.
		// Note: keeps expired entries in memory until RestoreSenders/RestoreReceivers runs so the caller can notify Vert.x!
		public void Initialize(string userId, string appFolderName = "P2PTransferLib", string customSecret = null, string baseDirectoryOverride = null)
		{
			if (string.IsNullOrWhiteSpace(userId))
				throw new ArgumentException("userId must not be empty.", nameof(userId));

			string cleanUserId = userId.Trim();
			string cleanAppFolder = string.IsNullOrWhiteSpace(appFolderName) ? "P2PTransferLib" : appFolderName.Trim();

			string rootDir = !string.IsNullOrWhiteSpace(baseDirectoryOverride)
				? baseDirectoryOverride.Trim()
				: Path.Combine(
					Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
					cleanAppFolder,
					"P2PState");

			string fileName = _buildSafeUserFileName(cleanUserId);

			lock (_syncLock)
			{
				_userId = cleanUserId;
				_stateFilePath = Path.Combine(rootDir, fileName);
				_backupFilePath = _stateFilePath + ".bak";
				_deriveKeys(cleanUserId, customSecret, out _aesKey, out _hmacKey);
				_sendMap.Clear();
				_receiveMap.Clear();
				_isInitialized = true;
			}

			_log($"Initialized for userId='{cleanUserId}' -> '{_stateFilePath}'");
			LoadAll(pruneExpired: false);
		}

		// Detaches events and clears in-memory state (call on user logout; keeps encrypted file on disk for next login).
		public void Reset()
		{
			Detach();
			lock (_syncLock)
			{
				_sendMap.Clear();
				_receiveMap.Clear();
				_userId = null;
				_stateFilePath = null;
				_backupFilePath = null;
				_aesKey = null;
				_hmacKey = null;
				_isInitialized = false;
			}
		}

		// Optionally attaches to P2PSenderNode / P2PReceiver OnProgress events for automatic status persistence.
		public void Attach(P2PSenderNode sender = null, P2PReceiver receiver = null)
		{
			Detach();
			_attachedSender = sender;
			_attachedReceiver = receiver;
			if (_attachedSender != null)
			{
				_attachedSender.OnProgress += _onSenderProgress;
			}
			if (_attachedReceiver != null)
			{
				_attachedReceiver.OnProgress += _onReceiverProgress;
			}
			_log($"Attached auto-sync (sender={_attachedSender != null}, receiver={_attachedReceiver != null}).");
		}

		public void Detach()
		{
			if (_attachedSender != null)
			{
				_attachedSender.OnProgress -= _onSenderProgress;
				_attachedSender = null;
			}
			if (_attachedReceiver != null)
			{
				_attachedReceiver.OnProgress -= _onReceiverProgress;
				_attachedReceiver = null;
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Load All & Query)
		// Loads and decrypts all saved Send/Receive records for the current userId.
		public P2PUserStateSnapshot LoadAll(bool pruneExpired = false)
		{
			lock (_syncLock)
			{
				if (!_isInitialized)
					throw new InvalidOperationException("P2PStateStore.Initialize(userId) must be called before LoadAll().");

				_sendMap.Clear();
				_receiveMap.Clear();

				P2PUserStateDocument doc;
				bool loaded = _tryReadDocumentFromFile(_stateFilePath, out doc);
				if (!loaded && File.Exists(_backupFilePath))
				{
					_log("Primary state file unavailable or damaged; trying backup (.bak)...");
					loaded = _tryReadDocumentFromFile(_backupFilePath, out doc);
				}

				bool modified = false;
				if (loaded && doc != null)
				{
					if (doc.mSendItems != null)
					{
						foreach (var rec in doc.mSendItems)
						{
							if (rec == null || string.IsNullOrWhiteSpace(rec.mChId) || string.IsNullOrWhiteSpace(rec.mMsgId))
								continue;

							if (pruneExpired && _evaluateExpiration(rec.mRegDate, rec.mExpireUtcTicks, out _, out _))
							{
								modified = true;
								continue;
							}

							if (_classifySendStatus(rec.mStatus) > 0)
							{
								_sendMap[rec.mFileKey] = rec;
							}
							else
							{
								modified = true;
							}
						}
					}

					if (doc.mReceiveItems != null)
					{
						foreach (var rec in doc.mReceiveItems)
						{
							if (rec == null || string.IsNullOrWhiteSpace(rec.mChId) || string.IsNullOrWhiteSpace(rec.mMsgId))
								continue;

							if (pruneExpired && _evaluateExpiration(rec.mRegDate, rec.mExpireUtcTicks, out _, out _))
							{
								modified = true;
								continue;
							}

							if (_classifyReceiveStatus(rec.mStatus) > 0)
							{
								_receiveMap[rec.mTaskKey] = rec;
							}
							else
							{
								modified = true;
							}
						}
					}
				}

				if (modified)
				{
					_saveLocked();
				}

				_log($"Loaded state for userId='{_userId}' (send:{_sendMap.Count}, receive:{_receiveMap.Count}).");

				return new P2PUserStateSnapshot
				{
					mUserId = _userId,
					mLoadedTimeUtc = DateTime.UtcNow,
					mSendItems = _sendMap.Values.Select(x => x.Clone()).ToList(),
					mReceiveItems = _receiveMap.Values.Select(x => x.Clone()).ToList()
				};
			}
		}

		public List<P2PSendStateRecord> GetSavedSendList(string chId = null)
		{
			lock (_syncLock)
			{
				var query = _sendMap.Values.AsEnumerable();
				if (!string.IsNullOrWhiteSpace(chId))
				{
					string targetCh = chId.Trim();
					query = query.Where(x => string.Equals(x.mChId, targetCh, StringComparison.OrdinalIgnoreCase));
				}
				return query.Select(x => x.Clone()).OrderBy(x => x.mCreatedUtcTicks).ToList();
			}
		}

		public List<P2PReceiveStateRecord> GetSavedReceiveList(string chId = null)
		{
			lock (_syncLock)
			{
				var query = _receiveMap.Values.AsEnumerable();
				if (!string.IsNullOrWhiteSpace(chId))
				{
					string targetCh = chId.Trim();
					query = query.Where(x => string.Equals(x.mChId, targetCh, StringComparison.OrdinalIgnoreCase));
				}
				return query.Select(x => x.Clone()).OrderBy(x => x.mCreatedUtcTicks).ToList();
			}
		}

		public P2PSendStateRecord GetSavedSendItem(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return null;
			lock (_syncLock)
			{
				return _sendMap.TryGetValue(_buildKey(chId, msgId), out var rec) ? rec.Clone() : null;
			}
		}

		public P2PReceiveStateRecord GetSavedReceiveItem(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return null;
			lock (_syncLock)
			{
				return _receiveMap.TryGetValue(_buildKey(chId, msgId), out var rec) ? rec.Clone() : null;
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Status-Driven Update: Add / Modify / Delete)
		// Updates Receiver state according to status:
		// - Ready: ignored (not saved)
		// - Connecting/WaitingQueue/Transferring/Merging/Paused/PausedBySender/Disconnected/Error: add or modify (unless already expired by mRegDate)
		// - Completed/Cancelled/CancelledBySender/Expired/FileMissing: delete
		public bool UpdateReceiveState(P2PReceiverItem item, string regDateUtc = null)
		{
			if (item == null) return false;
			return UpdateReceiveState(_fromReceiverItem(item, regDateUtc));
		}

		public bool UpdateReceiveState(P2PReceiveStateRecord record)
		{
			if (record == null || string.IsNullOrWhiteSpace(record.mChId) || string.IsNullOrWhiteSpace(record.mMsgId))
				return false;

			lock (_syncLock)
			{
				if (!_isInitialized) return false;

				string key = record.mTaskKey;
				int action = _classifyReceiveStatus(record.mStatus);

				// Ready -> do NOT store
				if (action == 0)
				{
					return false;
				}

				// Terminal state -> delete if present
				if (action < 0)
				{
					if (_receiveMap.Remove(key))
					{
						_log($"[Receive Removed] key='{key}', status={record.mStatus}");
						return _saveLocked();
					}
					return false;
				}

				P2PReceiveStateRecord next = record.Clone();
				next.mUpdatedUtcTicks = DateTime.UtcNow.Ticks;

				if (_receiveMap.TryGetValue(key, out var existing))
				{
					if (string.IsNullOrWhiteSpace(next.mRegDate)) next.mRegDate = existing.mRegDate;
					if (existing.mCreatedUtcTicks > 0 && (next.mCreatedUtcTicks <= 0 || existing.mCreatedUtcTicks < next.mCreatedUtcTicks))
					{
						next.mCreatedUtcTicks = existing.mCreatedUtcTicks;
					}
					if (string.IsNullOrEmpty(next.mFileName)) next.mFileName = existing.mFileName;
					if (string.IsNullOrEmpty(next.mSavedFilePath)) next.mSavedFilePath = existing.mSavedFilePath;
					if (string.IsNullOrEmpty(next.mPartFilePath)) next.mPartFilePath = existing.mPartFilePath;
					if (next.mFileSize <= 0) next.mFileSize = existing.mFileSize;
					if (next.mTotalChunks <= 0) next.mTotalChunks = existing.mTotalChunks;
					if (next.mExpireUtcTicks <= 0) next.mExpireUtcTicks = existing.mExpireUtcTicks;
				}

				// Sync timestamps from mRegDate if available
				if (TryParseUtcRegDate(next.mRegDate, out DateTime parsedRegUtc))
				{
					next.mCreatedUtcTicks = parsedRegUtc.Ticks;
					next.mExpireUtcTicks = parsedRegUtc.Add(ValidDuration).Ticks;
				}

				// Note: while actively Transferring/Merging, do not delete an in-progress transfer mid-flight;
				// for non-active states (e.g. Paused/Disconnected), skip storing if already expired.
				bool isActivelyTransferring = (next.mStatus == TransferStatus.Transferring || next.mStatus == TransferStatus.Merging);
				if (!isActivelyTransferring && _evaluateExpiration(next.mRegDate, next.mExpireUtcTicks, out _, out _))
				{
					if (_receiveMap.Remove(key))
					{
						_saveLocked();
					}
					_log($"[Receive Skipped Expired] key='{key}', mRegDate='{next.mRegDate}'");
					return false;
				}

				if (_receiveMap.TryGetValue(key, out var prev))
				{
					bool needDiskWrite = _isMeaningfulReceiveChange(prev, next);
					_receiveMap[key] = next;

					if (!needDiskWrite)
						return true;

					_log($"[Receive Updated] key='{key}', status={prev.mStatus}->{next.mStatus}, file='{next.mFileName}', chunk={next.mCurrentChunkIndex}/{next.mTotalChunks}");
					return _saveLocked();
				}
				else
				{
					if (next.mCreatedUtcTicks <= 0)
					{
						next.mCreatedUtcTicks = DateTime.UtcNow.Ticks;
					}
					_receiveMap[key] = next;
					_log($"[Receive Saved] key='{key}', status={next.mStatus}, file='{next.mFileName}', mRegDate='{next.mRegDate}'");
					return _saveLocked();
				}
			}
		}

		// Deletes a saved receive item from the encrypted store.
		public bool RemoveReceiveState(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return false;

			lock (_syncLock)
			{
				if (!_isInitialized) return false;
				string key = _buildKey(chId, msgId);
				if (_receiveMap.Remove(key))
				{
					_log($"[Receive Deleted] key='{key}'");
					return _saveLocked();
				}
				return false;
			}
		}

		// Unregisters a receive file from P2PReceiver AND removes it from the encrypted store (optionally deleting the .part file).
		public bool UnregisterReceiveAndRemoveState(P2PReceiver receiver, string chId, string msgId, string peerId = null, bool deletePartFile = false)
		{
			string partPath = null;
			if (deletePartFile)
			{
				var saved = GetSavedReceiveItem(chId, msgId);
				partPath = saved?.mPartFilePath;
				if (string.IsNullOrEmpty(partPath) && receiver != null)
				{
					var liveItem = receiver.GetRegisteredReceiveList(chId)
						.FirstOrDefault(x => string.Equals(x.mMsgId, (msgId ?? "").Trim(), StringComparison.OrdinalIgnoreCase));
					partPath = liveItem?.mPartFilePath;
				}
			}

			bool unregistered = receiver != null && receiver.UnregisterFileToReceive(chId, msgId, peerId);
			bool removed = RemoveReceiveState(chId, msgId);

			if (deletePartFile && !string.IsNullOrEmpty(partPath))
			{
				try { if (File.Exists(partPath)) File.Delete(partPath); } catch { }
			}

			return unregistered || removed;
		}

		// Updates Sender state according to status:
		// - Ready/Transferring/PausedBySender/Disconnected: add or modify
		// - Completed/Cancelled/CancelledBySender/Expired/FileMissing: delete
		public bool UpdateSendState(RegisteredFileItem item, string regDateUtc = null, TransferStatus? overrideStatus = null)
		{
			if (item == null) return false;
			return UpdateSendState(_fromRegisteredFile(item, regDateUtc, overrideStatus));
		}

		public bool UpdateSendState(P2PSendStateRecord record)
		{
			if (record == null || string.IsNullOrWhiteSpace(record.mChId) || string.IsNullOrWhiteSpace(record.mMsgId))
				return false;

			lock (_syncLock)
			{
				if (!_isInitialized) return false;

				string key = record.mFileKey;
				int action = _classifySendStatus(record.mStatus);

				if (action < 0)
				{
					if (_sendMap.Remove(key))
					{
						_log($"[Send Removed] key='{key}', status={record.mStatus}");
						return _saveLocked();
					}
					return false;
				}

				P2PSendStateRecord next = record.Clone();
				next.mUpdatedUtcTicks = DateTime.UtcNow.Ticks;

				if (_sendMap.TryGetValue(key, out var existing))
				{
					if (string.IsNullOrWhiteSpace(next.mRegDate)) next.mRegDate = existing.mRegDate;
					if (existing.mCreatedUtcTicks > 0 && next.mCreatedUtcTicks <= 0)
						next.mCreatedUtcTicks = existing.mCreatedUtcTicks;
					if (existing.mExpireUtcTicks > 0 && next.mExpireUtcTicks <= 0)
						next.mExpireUtcTicks = existing.mExpireUtcTicks;
				}

				if (TryParseUtcRegDate(next.mRegDate, out DateTime parsedRegUtc))
				{
					next.mCreatedUtcTicks = parsedRegUtc.Ticks;
					next.mExpireUtcTicks = parsedRegUtc.Add(ValidDuration).Ticks;
				}

				bool isActivelyTransferring = (next.mStatus == TransferStatus.Transferring);
				if (!isActivelyTransferring && _evaluateExpiration(next.mRegDate, next.mExpireUtcTicks, out _, out _))
				{
					if (_sendMap.Remove(key))
					{
						_saveLocked();
					}
					_log($"[Send Skipped Expired] key='{key}', mRegDate='{next.mRegDate}'");
					return false;
				}

				if (_sendMap.TryGetValue(key, out var prev))
				{
					bool needDiskWrite = _isMeaningfulSendChange(prev, next);
					_sendMap[key] = next;

					if (!needDiskWrite)
						return true;

					_log($"[Send Updated] key='{key}', status={prev.mStatus}->{next.mStatus}, file='{next.mFileName}'");
					return _saveLocked();
				}
				else
				{
					_sendMap[key] = next;
					_log($"[Send Saved] key='{key}', status={next.mStatus}, file='{next.mFileName}', mRegDate='{next.mRegDate}'");
					return _saveLocked();
				}
			}
		}

		// Convenience overload to update or delete an existing Send record by status only.
		public bool UpdateSendStatus(string chId, string msgId, TransferStatus status)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return false;

			lock (_syncLock)
			{
				if (!_isInitialized) return false;
				string key = _buildKey(chId, msgId);

				if (_classifySendStatus(status) < 0)
				{
					if (_sendMap.Remove(key))
					{
						_log($"[Send Removed] key='{key}', status={status}");
						return _saveLocked();
					}
					return false;
				}

				if (_sendMap.TryGetValue(key, out var existing))
				{
					bool paused = (status == TransferStatus.PausedBySender);
					if (existing.mStatus == status && existing.mIsPausedBySender == paused)
						return true;

					existing.mStatus = status;
					existing.mIsPausedBySender = paused;
					existing.mUpdatedUtcTicks = DateTime.UtcNow.Ticks;
					_log($"[Send Status Updated] key='{key}', status={status}");
					return _saveLocked();
				}
				return false;
			}
		}

		// Deletes a saved send item from the encrypted store.
		public bool RemoveSendState(string chId, string msgId)
		{
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return false;

			lock (_syncLock)
			{
				if (!_isInitialized) return false;
				string key = _buildKey(chId, msgId);
				if (_sendMap.Remove(key))
				{
					_log($"[Send Deleted] key='{key}'");
					return _saveLocked();
				}
				return false;
			}
		}

		// Unregisters a send file from P2PSenderNode AND removes it from the encrypted store.
		public bool UnregisterSendAndRemoveState(P2PSenderNode sender, string chId, string msgId)
		{
			bool unregistered = sender != null && sender.UnregisterFile(chId, msgId);
			bool removed = RemoveSendState(chId, msgId);
			return unregistered || removed;
		}

		// Snapshots all currently registered valid sender files from P2PSenderNode into the store.
		public int SyncRegisteredSenders(P2PSenderNode sender)
		{
			if (sender == null || !_isInitialized) return 0;

			int synced = 0;
			var registeredList = sender.GetRegisteredFiles();
			foreach (var item in registeredList)
			{
				if (UpdateSendState(item))
				{
					synced++;
				}
			}
			return synced;
		}

		// Flushes current in-memory state (including latest chunk progress) to disk immediately (e.g., on graceful app exit).
		public bool SaveNow()
		{
			lock (_syncLock)
			{
				return _saveLocked();
			}
		}

		// Removes all expired Send/Receive records (by mRegDate or mExpireUtcTicks) and saves.
		public int PruneExpired()
		{
			lock (_syncLock)
			{
				if (!_isInitialized) return 0;

				int removed = 0;
				foreach (var key in _sendMap.Where(kv => _evaluateExpiration(kv.Value.mRegDate, kv.Value.mExpireUtcTicks, out _, out _)).Select(kv => kv.Key).ToList())
				{
					_sendMap.Remove(key);
					removed++;
				}
				foreach (var key in _receiveMap.Where(kv => _evaluateExpiration(kv.Value.mRegDate, kv.Value.mExpireUtcTicks, out _, out _)).Select(kv => kv.Key).ToList())
				{
					_receiveMap.Remove(key);
					removed++;
				}

				if (removed > 0)
				{
					_saveLocked();
					_log($"Pruned {removed} expired state record(s).");
				}
				return removed;
			}
		}

		// Clears all stored Send/Receive entries for the current user.
		public void ClearAll(bool deleteFile = false)
		{
			lock (_syncLock)
			{
				_sendMap.Clear();
				_receiveMap.Clear();

				if (!_isInitialized) return;

				if (deleteFile)
				{
					try { if (File.Exists(_stateFilePath)) File.Delete(_stateFilePath); } catch { }
					try { if (File.Exists(_backupFilePath)) File.Delete(_backupFilePath); } catch { }
				}
				else
				{
					_saveLocked();
				}
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Startup Recovery)
		// - Sender: checks mRegDate expiration (expired -> not added, notifies onExpired for Vert.x),
		//           valid items are re-registered into P2PSenderNode as Ready so receivers can reconnect.
		public List<P2PSenderRestoreResult> RestoreSenders(
			P2PSenderNode sender,
			bool restorePausedAsReady = true,
			Action<P2PSenderRestoreResult> onExpired = null)
		{
			if (sender == null) throw new ArgumentNullException(nameof(sender));
			if (!_isInitialized) throw new InvalidOperationException("P2PStateStore.Initialize(userId) must be called first.");

			var results = new List<P2PSenderRestoreResult>();
			List<P2PSendStateRecord> savedList = GetSavedSendList();
			bool stateDirty = false;

			foreach (var rec in savedList)
			{
				var res = new P2PSenderRestoreResult
				{
					mChId = rec.mChId,
					mMsgId = rec.mMsgId,
					mRegDate = rec.mRegDate,
					mFileName = rec.mFileName,
					mLocalSourcePath = rec.mLocalSourcePath,
					mPreviousStatus = rec.mStatus
				};

				bool isExpired = _evaluateExpiration(rec.mRegDate, rec.mExpireUtcTicks, out DateTime regUtc, out DateTime expireUtc);
				if (isExpired)
				{
					res.mIsRestored = false;
					res.mIsExpired = true;
					res.mNeedsServerExpiredUpdate = true;
					res.mRestoredStatus = TransferStatus.Expired;
					res.mReason = $"Expired by mRegDate ('{rec.mRegDate}'); not added to sender (update status to Vert.x server).";
					lock (_syncLock) { _sendMap.Remove(rec.mFileKey); stateDirty = true; }
					results.Add(res);
					onExpired?.Invoke(res);
					continue;
				}

				if (string.IsNullOrWhiteSpace(rec.mLocalSourcePath) || !File.Exists(rec.mLocalSourcePath))
				{
					res.mIsRestored = false;
					res.mRestoredStatus = TransferStatus.FileMissing;
					res.mReason = $"Source file not found on disk: '{rec.mLocalSourcePath}'";
					lock (_syncLock) { _sendMap.Remove(rec.mFileKey); stateDirty = true; }
					results.Add(res);
					continue;
				}

				bool ok = sender.TryRegisterFile(rec.mChId, rec.mMsgId, rec.mLocalSourcePath, out RegisteredFileItem regItem, out string errMsg);
				if (!ok && regItem == null)
				{
					res.mIsRestored = false;
					res.mRestoredStatus = TransferStatus.Error;
					res.mReason = errMsg ?? "Failed to re-register sender file.";
					results.Add(res);
					continue;
				}

				// Preserve original creation & expiration timestamps (from mRegDate when available)
				if (regUtc > DateTime.MinValue)
					regItem.mCreatedUtcTicks = regUtc.Ticks;
				else if (rec.mCreatedUtcTicks > 0)
					regItem.mCreatedUtcTicks = rec.mCreatedUtcTicks;

				if (expireUtc > DateTime.MinValue)
					regItem.mExpireUtcTicks = expireUtc.Ticks;
				else if (rec.mExpireUtcTicks > 0)
					regItem.mExpireUtcTicks = rec.mExpireUtcTicks;

				_tryWriteRegDateProperty(regItem, rec.mRegDate);

				// Restore to Ready state by default so interrupted receivers can reconnect immediately
				bool keepPaused = !restorePausedAsReady && (rec.mIsPausedBySender || rec.mStatus == TransferStatus.PausedBySender);
				regItem.mIsPausedBySender = keepPaused;
				regItem.mIsCancelledBySender = false;

				TransferStatus restoredStatus = keepPaused ? TransferStatus.PausedBySender : TransferStatus.Ready;
				res.mIsRestored = true;
				res.mRestoredStatus = restoredStatus;
				res.mRegisteredItem = regItem;
				res.mReason = keepPaused ? "Restored as PausedBySender." : "Restored as Ready (waiting for receivers to resume).";

				lock (_syncLock)
				{
					var updated = _fromRegisteredFile(regItem, rec.mRegDate, restoredStatus);
					_sendMap[updated.mFileKey] = updated;
					stateDirty = true;
				}

				_log($"[Sender Restored] key='{rec.mFileKey}', file='{regItem.mFileName}', prev={rec.mStatus} -> now={restoredStatus}, ttl={regItem.mRemainingValidTimeText}");
				results.Add(res);
			}

			if (stateDirty)
			{
				lock (_syncLock) { _saveLocked(); }
			}

			return results;
		}

		// - Receiver: checks mRegDate expiration (expired -> not added, notifies onExpired for Vert.x),
		//             inspects .part progress, and registers valid items as Paused (does NOT auto-connect).
		//             Transfer resumes only when the user clicks Resume and calls ResumeReceiverAsync().
		public List<P2PReceiverRestoreResult> RestoreReceivers(
			P2PReceiver receiver,
			bool checkPartTimestamp = true,
			Action<P2PReceiverRestoreResult> onExpired = null)
		{
			if (receiver == null) throw new ArgumentNullException(nameof(receiver));
			if (!_isInitialized) throw new InvalidOperationException("P2PStateStore.Initialize(userId) must be called first.");

			var results = new List<P2PReceiverRestoreResult>();
			List<P2PReceiveStateRecord> savedList = GetSavedReceiveList();
			bool stateDirty = false;

			foreach (var rec in savedList)
			{
				var res = new P2PReceiverRestoreResult
				{
					mChId = rec.mChId,
					mMsgId = rec.mMsgId,
					mRegDate = rec.mRegDate,
					mFileName = rec.mFileName,
					mServerIp = rec.mServerIp,
					mServerPort = rec.mServerPort,
					mTotalBytes = rec.mFileSize,
					mPreviousStatus = rec.mStatus
				};

				bool isExpired = _evaluateExpiration(rec.mRegDate, rec.mExpireUtcTicks, out DateTime regUtc, out DateTime expireUtc);
				if (isExpired)
				{
					res.mIsRestored = false;
					res.mIsExpired = true;
					res.mNeedsServerExpiredUpdate = true;
					res.mCurrentStatus = TransferStatus.Expired;
					res.mReason = $"Expired by mRegDate ('{rec.mRegDate}'); not added to receiver (update status to Vert.x server).";
					lock (_syncLock) { _receiveMap.Remove(rec.mTaskKey); stateDirty = true; }
					results.Add(res);
					onExpired?.Invoke(res);
					continue;
				}

				_inspectPartFile(
					rec,
					checkPartTimestamp,
					out bool isAlreadyCompleted,
					out bool hasValidPart,
					out string resolvedPartPath,
					out string resolvedFinalPath,
					out long savedBytes,
					out int savedChunks,
					out int totalChunks,
					out double savedPct,
					out string partNote);

				res.mHasPartFile = hasValidPart;
				res.mPartSavedBytes = savedBytes;
				res.mPartSavedChunks = savedChunks;
				res.mTotalChunks = totalChunks;
				res.mPartSavedPercentage = savedPct;
				res.mPartFilePath = resolvedPartPath;

				if (isAlreadyCompleted)
				{
					res.mIsRestored = false;
					res.mCurrentStatus = TransferStatus.Completed;
					res.mReason = partNote;
					lock (_syncLock) { _receiveMap.Remove(rec.mTaskKey); stateDirty = true; }
					results.Add(res);
					continue;
				}

				DateTime? resolvedExpireUtc = expireUtc > DateTime.MinValue
					? (DateTime?)expireUtc
					: (rec.mExpireUtcTicks > 0 ? (DateTime?)rec.mExpireTimeUtc : null);

				bool registered = receiver.TryRegisterReceiveFile(
					rec.mServerIp,
					rec.mServerPort,
					rec.mPeerId,
					rec.mPeerName,
					rec.mChId,
					rec.mMsgId,
					rec.mDownloadFolder,
					out P2PReceiverItem item,
					out string errMsg,
					rec.mFileName,
					rec.mFileSize,
					resolvedExpireUtc);

				if (!registered && item == null)
				{
					res.mIsRestored = false;
					res.mCurrentStatus = TransferStatus.Error;
					res.mReason = errMsg ?? "Failed to restore receiver item.";
					results.Add(res);
					continue;
				}

				// Restore saved metadata & verified .part file info onto P2PReceiverItem
				if (!string.IsNullOrEmpty(rec.mFileName)) item.mFileName = rec.mFileName;
				if (rec.mFileSize > 0) item.mFileSize = rec.mFileSize;
				if (totalChunks > 0) item.mTotalChunks = totalChunks;

				if (regUtc > DateTime.MinValue)
					item.mStartedTime = regUtc.ToLocalTime();
				else if (rec.mCreatedUtcTicks > 0)
					item.mStartedTime = rec.mCreatedTimeUtc.ToLocalTime();

				if (resolvedExpireUtc.HasValue)
					item.mExpireTimeUtc = resolvedExpireUtc.Value;

				_tryWriteRegDateProperty(item, rec.mRegDate);

				if (hasValidPart)
				{
					item.mPartFilePath = resolvedPartPath;
					item.mSavedFilePath = resolvedFinalPath;
					item.mCurrentChunkIndex = savedChunks;
				}
				else
				{
					item.mPartFilePath = null;
					item.mCurrentChunkIndex = 0;
				}

				// Always restore into Paused state (or PausedBySender if sender paused) without auto-connecting;
				// transfer starts only when the user clicks Resume and calls ResumeReceiverAsync().
				TransferStatus restoredStatus = (rec.mStatus == TransferStatus.PausedBySender)
					? TransferStatus.PausedBySender
					: TransferStatus.Paused;
				item.mStatus = restoredStatus;

				lock (_syncLock)
				{
					var updated = _fromReceiverItem(item, rec.mRegDate);
					updated.mStatus = restoredStatus;
					_receiveMap[updated.mTaskKey] = updated;
					stateDirty = true;
				}

				res.mIsRestored = true;
				res.mCurrentStatus = restoredStatus;
				res.mReceiverItem = item;
				res.mReason = $"Restored as {restoredStatus} ({savedPct:0.0}% saved, waiting for user Resume). {partNote}";

				_log($"[Receiver Restored] key='{rec.mTaskKey}', file='{item.mFileName}', prev={rec.mStatus} -> now={restoredStatus}, part={hasValidPart} ({savedPct:0.0}%)");
				results.Add(res);
			}

			if (stateDirty)
			{
				lock (_syncLock) { _saveLocked(); }
			}

			return results;
		}

		// Reconnects and resumes a single restored receiver item when the user clicks Resume.
		// Checks mRegDate expiration first: if expired while paused, removes from store and invokes onExpired (does not connect).
		public async Task<P2PReceiverItem> ResumeReceiverAsync(
			P2PReceiver receiver,
			string chId,
			string msgId,
			Action<P2PReceiveStateRecord> onExpired = null)
		{
			if (receiver == null) throw new ArgumentNullException(nameof(receiver));
			if (string.IsNullOrWhiteSpace(chId) || string.IsNullOrWhiteSpace(msgId)) return null;

			string cleanCh = chId.Trim();
			string cleanMsg = msgId.Trim();

			var saved = GetSavedReceiveItem(cleanCh, cleanMsg);
			if (saved != null && _evaluateExpiration(saved.mRegDate, saved.mExpireUtcTicks, out _, out _))
			{
				RemoveReceiveState(cleanCh, cleanMsg);
				var existingItem = receiver.GetRegisteredReceiveList(cleanCh)
					.FirstOrDefault(x => string.Equals(x.mMsgId, cleanMsg, StringComparison.OrdinalIgnoreCase));
				if (existingItem != null)
				{
					existingItem.mStatus = TransferStatus.Expired;
				}
				onExpired?.Invoke(saved);
				return existingItem;
			}

			var item = receiver.GetRegisteredReceiveList(cleanCh)
				.FirstOrDefault(x => string.Equals(x.mMsgId, cleanMsg, StringComparison.OrdinalIgnoreCase));

			if (item == null)
			{
				if (saved == null)
					return null;

				_evaluateExpiration(saved.mRegDate, saved.mExpireUtcTicks, out _, out DateTime expireUtc);
				DateTime? resolvedExpireUtc = expireUtc > DateTime.MinValue
					? (DateTime?)expireUtc
					: (saved.mExpireUtcTicks > 0 ? (DateTime?)saved.mExpireTimeUtc : null);

				if (!receiver.TryRegisterReceiveFile(
					saved.mServerIp, saved.mServerPort, saved.mPeerId, saved.mPeerName,
					saved.mChId, saved.mMsgId, saved.mDownloadFolder,
					out item, out _, saved.mFileName, saved.mFileSize, resolvedExpireUtc) && item == null)
				{
					return null;
				}

				if (!string.IsNullOrEmpty(saved.mPartFilePath) && File.Exists(saved.mPartFilePath))
				{
					item.mPartFilePath = saved.mPartFilePath;
					item.mSavedFilePath = saved.mSavedFilePath;
				}
			}

			// If previously marked PausedBySender while offline (not connected), reset status to Disconnected
			// so P2PReceiver.StartDownloadAsync actually connects and checks live sender state.
			if (!item.mIsConnected && item.mStatus == TransferStatus.PausedBySender)
			{
				item.mStatus = TransferStatus.Disconnected;
			}

			var started = await receiver.StartDownloadAsync(cleanCh, cleanMsg).ConfigureAwait(false);
			if (started != null && _isInitialized)
			{
				UpdateReceiveState(started, saved?.mRegDate);
			}
			return started;
		}

		public void Dispose()
		{
			Detach();
		}
	}
}
