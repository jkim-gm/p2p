using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using P2PTransferLib;

namespace P2PSampleApp
{
	public static class P2PLib
	{
		private static readonly P2PSenderNode _sender = P2PSenderNode.Instance;
		private static readonly P2PReceiver _receiver = P2PReceiver.Instance;
		private static readonly P2PFileWatch _watcher = P2PFileWatch.Instance;

		private static bool _initialized = false;
		private static bool _enableOnLog = false;
		private static bool _enableWatcher = false;

		public static bool IsServerRunning => _sender.IsRunning;
		public static int MaxConcurrentReceivers => _sender.MaxConcurrentReceivers;
		public static int SpeedLimitKbps => _sender.SpeedLimitKbps;

		public static event Action<string> OnSenderLog;
		public static event Action<string> OnReceiverLog;
		public static event EventHandler<TransferProgressEventArgs> OnSendProgress;
		public static event EventHandler<TransferProgressEventArgs> OnReceiveProgress;
		public static event EventHandler<FileWatchEventArgs> OnFileMissing;

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private static void _sender_OnLog(string msg) => _runOnUI(() => OnSenderLog?.Invoke(msg));

		private static void _receiver_OnLog(string msg) => _runOnUI(() => OnReceiverLog?.Invoke(msg));

		private static void _watcher_OnLog(string msg)
		{
			_runOnUI(() =>
			{
				OnSenderLog?.Invoke(msg);
				OnReceiverLog?.Invoke(msg);
			});
		}

		private static void _sender_OnProgress(object sender, TransferProgressEventArgs e) => _runOnUI(() => OnSendProgress?.Invoke(sender, e));

		private static void _receiver_OnProgress(object sender, TransferProgressEventArgs e)
		{
			//if (e.mStatus == TransferStatus.Completed && !string.IsNullOrEmpty(e.mSavedFilePath))
			//{
			//	_watcher.RegisterWatch(e.mChId, e.mMsgId, e.mSavedFilePath);
			//}
			_runOnUI(() => OnReceiveProgress?.Invoke(sender, e));
		}

		private static void _watcher_OnFileMissing(object sender, FileWatchEventArgs e) => _runOnUI(() => OnFileMissing?.Invoke(sender, e));

		private static void _runOnUI(Action action)
		{
			var dispatcher = Application.Current?.Dispatcher;
			if (dispatcher == null || dispatcher.CheckAccess())
			{
				action();
			}
			else
			{
				dispatcher.BeginInvoke(action);
			}
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (Lifecycle)
		// Call this on [App.xaml.cs] OnStartup/OnExit once.
		public static void Initialize(bool enWatcher = false, bool enOnLog = false)
		{
			if (_initialized)
			{
				return;
			}
			_initialized = true;
			_enableWatcher = enWatcher;
			_enableOnLog = enOnLog;
			if (_enableOnLog)
			{
				_sender.OnLog += _sender_OnLog;
				_receiver.OnLog += _receiver_OnLog;
				if (_enableWatcher)
				{
					_watcher.OnLog += _watcher_OnLog;
				}
			}

			_sender.OnProgress += _sender_OnProgress;
			_receiver.OnProgress += _receiver_OnProgress;
			if (_enableWatcher)
			{
				_watcher.OnFileMissing += _watcher_OnFileMissing;
			}
		}

		public static void Shutdown()
		{
			if (!_initialized)
			{
				return;
			}
			_initialized = false;

			if (_enableOnLog)
			{
				_sender.OnLog -= _sender_OnLog;
				_receiver.OnLog -= _receiver_OnLog;
				if (_enableWatcher)
				{
					_watcher.OnLog -= _watcher_OnLog;
				}
			}

			_sender.OnProgress -= _sender_OnProgress;
			_receiver.OnProgress -= _receiver_OnProgress;
			if (_enableWatcher)
			{
				_watcher.OnFileMissing -= _watcher_OnFileMissing;
			}

			_watcher.Dispose();
			_receiver.Dispose();
			_sender.Dispose();
		}

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (P2P Sender API)
		public static bool StartSender(int port = 9002, string bindIp = "127.0.0.1")
		{
			Initialize();
			return _sender.StartServer(port, bindIp);
		}

		public static void StopSender() => _sender.StopServer();

		public static void SetSenderOptions(int maxConcurrentReceivers, int speedLimitKbps)
		{
			_sender.MaxConcurrentReceivers = maxConcurrentReceivers;
			_sender.SpeedLimitKbps = speedLimitKbps;
		}

		public static bool RegisterFileToSend(string chId, string msgId, string filePath, out string errorMsg)
		{
			Initialize();
			if (_sender.TryRegisterFile(chId, msgId, filePath, out var item, out errorMsg))
			{
				if (_enableWatcher)
				{
					_watcher.RegisterWatch(item.mChId, item.mMsgId, item.mLocalSourcePath);
				}
				return true;
			}
			return false;
		}

		public static bool UnregisterFileToSend(string chId, string msgId, string filePath = null)
		{
			if (_enableWatcher)
			{
				_watcher.UnregisterWatch(chId, msgId);
			}
			return _sender.UnregisterFile(chId, msgId);
		}

		public static void PauseSend(string chId = null, string msgId = null) => _sender.PauseTransfer(chId, msgId);
		public static void ResumeSend(string chId = null, string msgId = null) => _sender.ResumeTransfer(chId, msgId);
		public static void CancelSend(string chId, string msgId, string peerId = null) => _sender.CancelTransfer(chId, msgId, peerId);

		public static SenderFileStatusInfo GetSendFileStatus(string chId, string msgId) => _sender.GetSenderFileStatus(chId, msgId);
		public static List<RegisteredFileItem> GetRegisteredSendFiles(string chId = null) => _sender.GetRegisteredFiles(chId);
		public static List<SenderTransferStatusItem> GetSenderPeerList(string chId = null, string msgId = null) => _sender.GetSenderTransferList(chId, msgId);

		public static string FormatBytes(long bytes) => P2PSenderNode.FormatBytes(bytes);

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS (P2P Receiver API)
		public static bool RegisterFileToReceive(
			string serverIp,
			int serverPort,
			string peerId,
			string peerName,
			string chId,
			string msgId,
			string downloadFolder,
			out string errorMsg,
			string fileName = null,
			long fileSize = 0,
			DateTime? expireTimeUtc = null)
		{
			Initialize();
			return _receiver.TryRegisterReceiveFile(
				serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder,
				out _, out errorMsg, fileName, fileSize, expireTimeUtc);
		}

		public static bool UnregisterFileToReceive(string chId, string msgId, string peerId = null) => _receiver.UnregisterFileToReceive(chId, msgId, peerId);

		public static Task<P2PReceiverItem> StartDownloadAsync(string chId, string msgId, string downloadFolder = null)
		{
			Initialize();
			return _receiver.StartDownloadAsync(chId, msgId, downloadFolder);
		}

		public static Task<PartialDownloadCheckResult> CheckPartialProgressFromServerAsync(
			string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder)
		{
			return _receiver.CheckPartialProgressFromServerAsync(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder);
		}

		public static void PauseReceive(string chId = null, string msgId = null, string peerId = null) => _receiver.PauseDownload(chId, msgId, peerId);
		public static void ResumeReceive(string chId = null, string msgId = null, string peerId = null) => _receiver.ResumeDownload(chId, msgId, peerId);
		public static void CancelReceive(string chId = null, string msgId = null, string peerId = null) => _receiver.CancelDownload(chId, msgId, peerId);

		public static List<P2PReceiverItem> GetRegisteredReceiveList(string chId = null) => _receiver.GetRegisteredReceiveList(chId);
		public static List<P2PReceiverItem> GetActiveReceiveList(string chId = null) => _receiver.GetActiveReceiverList(chId);
	}
}
