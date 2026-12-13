using System;
using System.IO;
using System.Windows;
using Microsoft.Win32;
using P2PTransferLib;

namespace P2PSampleApp
{
	// Sample window that routes all P2P send/receive/file-watch calls through the unified P2PLib wrapper
	// so any window can control transfers and observe logs via P2PLib methods.
	public partial class MainWindow : Window
	{
		public MainWindow()
		{
			InitializeComponent();

			TxtDownloadFolder.Text = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");

			// Subscribe to unified P2PLib events (UI thread marshaling is handled inside P2PLib)
			P2PLib.OnSenderLog += _appendSenderLog;
			P2PLib.OnReceiverLog += _appendReceiverLog;
			P2PLib.OnSendProgress += _p2pLib_OnSendProgress;
			P2PLib.OnReceiveProgress += _p2pLib_OnReceiveProgress;
			P2PLib.OnFileMissing += _p2pLib_OnFileMissing;

			_appendSenderLog("=== [안내] 1. '서버 시작(포트 오픈)' 클릭 -> 2. '파일 + chID/msgID 등록' 클릭 ===");
			_appendReceiverLog("=== [안내] 1. '1. 수신 파일 등록 (Register)' 클릭 -> 2. '2. 다운로드 시작 (Start)' 클릭 ===");
		}

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private void _p2pLib_OnSendProgress(object sender, TransferProgressEventArgs e)
		{
			string revertTag = e.mIsSenderStatusRevertEvent ? " [5초후 상태복귀]" : "";
			_appendSenderLog($"   -> [OnProgress] 송신대표={e.mSenderStatusText}({e.mSenderStatus}){revertTag} | 세션상태={e.mStatus} | 수신자={e.mPeerName}({e.mPeerId}) | chID={e.mChId}, msgID={e.mMsgId} | 진행률={e.mProgressPercentage:0.0}% ({e.mCurrentChunkIndex}/{e.mTotalChunks}) | {e.mMessage}");
		}

		private void _p2pLib_OnReceiveProgress(object sender, TransferProgressEventArgs e)
		{
			_appendReceiverLog($"   -> [OnProgress] 상태={e.mStatus} | 사번={e.mPeerId}({e.mPeerName}) | chID={e.mChId}, msgID={e.mMsgId} | 진행률={e.mProgressPercentage:0.0}% ({e.mCurrentChunkIndex}/{e.mTotalChunks}) | 남은유효시간={e.mRemainingValidTime:mm\\:ss} | {e.mMessage}");
		}

		private void _p2pLib_OnFileMissing(object sender, FileWatchEventArgs e)
		{
			string alert = $"   -> [P2PFileWatch.OnFileMissing 이벤트] 상태={e.mStatus} | chID={e.mChId}, msgID={e.mMsgId} ({e.mFileName}) | {e.mMessage}";
			_appendSenderLog(alert);
			_appendReceiverLog(alert);
		}

		private void _applyServerOptions()
		{
			int maxR = int.TryParse(TxtMaxReceivers.Text.Trim(), out int m) ? m : 3;
			int spd = int.TryParse(TxtSpeedLimit.Text.Trim(), out int s) ? s : 0;
			P2PLib.SetSenderOptions(maxR, spd);
		}

		private void _createDummyFile(string path, int sizeBytes)
		{
			if (File.Exists(path) && new FileInfo(path).Length == sizeBytes) return;
			byte[] buf = new byte[sizeBytes];
			new Random(42).NextBytes(buf);
			File.WriteAllBytes(path, buf);
		}

		private void _appendSenderLog(string text)
		{
			TxtSenderLog.AppendText(text + Environment.NewLine);
			TxtSenderLog.ScrollToEnd();
		}

		private void _appendReceiverLog(string text)
		{
			TxtReceiverLog.AppendText(text + Environment.NewLine);
			TxtReceiverLog.ScrollToEnd();
		}

		//----------------------------------------------------------------------------
		// UI EVENT HANDLERS (Sender)
		private void BtnStartServer_Click(object sender, RoutedEventArgs e)
		{
			try
			{
				int port = int.TryParse(TxtServerPort.Text.Trim(), out int p) ? p : 9002;
				string bindIp = TxtServerBindIp.Text.Trim();

				_applyServerOptions();
				P2PLib.StartSender(port, bindIp);
			}
			catch (Exception ex)
			{
				_appendSenderLog("[오류] " + ex.Message);
			}
		}

		private void BtnStopServer_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.StopSender();
		}

		private void BtnApplyServerOptions_Click(object sender, RoutedEventArgs e)
		{
			_applyServerOptions();
			_appendSenderLog($"[옵션 적용] 동시전송 제한={P2PLib.MaxConcurrentReceivers}개, 속도제한={P2PLib.SpeedLimitKbps} KB/s");
		}

		private void BtnBrowseFile_Click(object sender, RoutedEventArgs e)
		{
			var dlg = new OpenFileDialog { Title = "등록할 파일 선택" };
			if (dlg.ShowDialog() == true)
			{
				TxtRegisterFilePath.Text = dlg.FileName;
			}
		}

		private void BtnRegisterFile_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.RegisterFileToSend(
				TxtRegisterChId.Text.Trim(),
				TxtRegisterMsgId.Text.Trim(),
				TxtRegisterFilePath.Text.Trim(),
				out _);
		}

		private void BtnUnregisterFile_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.UnregisterFileToSend(
				TxtRegisterChId.Text.Trim(),
				TxtRegisterMsgId.Text.Trim(),
				TxtRegisterFilePath.Text.Trim());
		}

		private void BtnCreateDummyAndRegister_Click(object sender, RoutedEventArgs e)
		{
			try
			{
				if (!P2PLib.IsServerRunning)
				{
					BtnStartServer_Click(null, null);
				}

				string sampleDir = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "SampleFiles");
				if (!Directory.Exists(sampleDir)) Directory.CreateDirectory(sampleDir);

				string chId = TxtRegisterChId.Text.Trim();

				for (int i = 1; i <= 5; i++)
				{
					string file = Path.Combine(sampleDir, $"SampleData_{i}.bin");
					_createDummyFile(file, 1536 * 1024); // 1.5MB each (24 chunks)
					if (i == 1) TxtRegisterFilePath.Text = file;

					P2PLib.RegisterFileToSend(chId, $"MSG_100{i}", file, out _);
				}
			}
			catch (Exception ex)
			{
				_appendSenderLog("[더미 생성 오류] " + ex.Message);
			}
		}

		private void BtnShowSenderList_Click(object sender, RoutedEventArgs e)
		{
			var registeredFiles = P2PLib.GetRegisteredSendFiles();
			_appendSenderLog($"=== [1. 등록된 송신 파일 목록 및 대표상태(GetSendFileStatus): 총 {registeredFiles.Count}개] ===");
			foreach (var f in registeredFiles)
			{
				var st = P2PLib.GetSendFileStatus(f.mChId, f.mMsgId);
				_appendSenderLog($"   * chID:{f.mChId} | msgID:{f.mMsgId} | 파일명:{f.mFileName} ({P2PLib.FormatBytes(f.mFileSize)}) | 대표상태:{st.mStatusText}({st.mStatus}, 기본:{st.mBaseStatus}) | 전송중:{st.mActiveTransferringCount}명 | 유효시간:{f.mRemainingValidTimeText}");
			}

			var transferList = P2PLib.GetSenderPeerList();
			_appendSenderLog($"=== [2. 수신자별 송신 진행/완료 목록: 총 {transferList.Count}건] ===");
			foreach (var t in transferList)
			{
				_appendSenderLog($"   * 수신자:{t.mPeerName}({t.mPeerId}) | chID:{t.mChId} | msgID:{t.mMsgId} ({t.mFileName}) | 상태:{t.mStatus} | 진행률:{t.mProgressPercentage:0.0}% ({t.mCurrentChunkIndex}/{t.mTotalChunks}) | 유효시간:{t.mRemainingValidTimeText}");
			}
		}

		private void BtnSenderPauseAll_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.PauseSend();
		}

		private void BtnSenderResumeAll_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.ResumeSend();
		}

		private void BtnCancelSenderTransfer_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.CancelSend(TxtRegisterChId.Text.Trim(), TxtRegisterMsgId.Text.Trim());
		}

		private void BtnDeleteSenderFileTest_Click(object sender, RoutedEventArgs e)
		{
			string chId = TxtRegisterChId.Text.Trim();
			string msgId = TxtRegisterMsgId.Text.Trim();
			var list = P2PLib.GetRegisteredSendFiles(chId);
			var target = list.Find(x => x.mMsgId == msgId) ?? (list.Count > 0 ? list[0] : null);

			if (target != null && File.Exists(target.mLocalSourcePath))
			{
				File.Delete(target.mLocalSourcePath);
			}
			else
			{
				_appendSenderLog("[안내] 삭제 테스트할 등록된 원본 파일이 존재하지 않습니다.");
			}
		}

		private void BtnClearSenderLog_Click(object sender, RoutedEventArgs e)
		{
			TxtSenderLog.Clear();
		}

		//----------------------------------------------------------------------------
		// UI EVENT HANDLERS (Receiver)
		private void BtnRegisterReceive_Click(object sender, RoutedEventArgs e)
		{
			int serverPort = int.TryParse(TxtTargetServerPort.Text.Trim(), out int p) ? p : -1;

			// [Step 1] Register in receive list only (does not start download yet; status: Ready)
			P2PLib.RegisterFileToReceive(
				TxtTargetServerIp.Text.Trim(),
				serverPort,
				TxtPeerId.Text.Trim(),
				TxtPeerName.Text.Trim(),
				TxtRequestChId.Text.Trim(),
				TxtRequestMsgId.Text.Trim(),
				TxtDownloadFolder.Text.Trim(),
				out _);
		}

		private async void BtnStartReceive_Click(object sender, RoutedEventArgs e)
		{
#if AWAIT_RESPONSE
			// [Step 2] Connect and start downloading the registered (chID, msgID) file, awaiting connection result
			var item = await P2PLib.StartDownloadAsync(
				TxtRequestChId.Text.Trim(),
				TxtRequestMsgId.Text.Trim(),
				TxtDownloadFolder.Text.Trim());

			if (item == null) return;

			if (item.mIsConnected)
			{
				_appendReceiverLog($"   -> [연결 성공] 송신자 서버 연결 및 인증 완료! (상태:{item.mStatus}, 파일명:{item.mFileName})");
			}
			else
			{
				_appendReceiverLog($"   -> [연결 실패/거부] 상태:{item.mStatus}, 오류코드:{item.mLastErrorCode} | {item.mLastErrorMessage}");
			}
#else
			_ = P2PLib.StartDownloadAsync(
				TxtRequestChId.Text.Trim(),
				TxtRequestMsgId.Text.Trim(),
				TxtDownloadFolder.Text.Trim());
#endif
		}

		private async void BtnCheckPartialProgress_Click(object sender, RoutedEventArgs e)
		{
			int serverPort = int.TryParse(TxtTargetServerPort.Text.Trim(), out int p) ? p : -1;

			PartialDownloadCheckResult check = await P2PLib.CheckPartialProgressFromServerAsync(
				TxtTargetServerIp.Text.Trim(),
				serverPort,
				TxtPeerId.Text.Trim(),
				TxtPeerName.Text.Trim(),
				TxtRequestChId.Text.Trim(),
				TxtRequestMsgId.Text.Trim(),
				TxtDownloadFolder.Text.Trim());

			_appendReceiverLog($"   -> [사전 확인 결과] 파일명:{check.mFileName ?? "(미확인)"} | 중지된파일존재:{check.mHasPartialFile} | 기존진행률:{check.mSavedPercentage:0.0}% ({check.mSavedChunkCount}/{check.mTotalChunks} 패킷) | {check.mSummaryMessage}");
		}

		private void BtnTestMultiConcurrentReceive_Click(object sender, RoutedEventArgs e)
		{
			if (!P2PLib.IsServerRunning || P2PLib.GetRegisteredSendFiles().Count < 5)
			{
				BtnCreateDummyAndRegister_Click(null, null);
			}

			string serverIp = TxtTargetServerIp.Text.Trim();
			int serverPort = int.TryParse(TxtTargetServerPort.Text.Trim(), out int p) ? p : 9002;
			string chId = TxtRequestChId.Text.Trim();
			string folder = TxtDownloadFolder.Text.Trim();

			string[] peerIds = { "EMP_2001", "EMP_2002", "EMP_2003", "EMP_2004", "EMP_2005" };
			string[] peerNames = { "홍길동", "김철수", "이영희", "박민수", "최지훈" };
			for (int i = 0; i < 5; i++)
			{
				string msgId = $"MSG_100{i + 1}";
				P2PLib.RegisterFileToReceive(serverIp, serverPort, peerIds[i], peerNames[i], chId, msgId, folder, out _);
				_ = P2PLib.StartDownloadAsync(chId, msgId);
			}
		}

		private void BtnShowReceiverList_Click(object sender, RoutedEventArgs e)
		{
			var allList = P2PLib.GetRegisteredReceiveList();
			var activeList = P2PLib.GetActiveReceiveList();

			_appendReceiverLog($"=== [수신 목록 조회: 전체 {allList.Count}개 / 현재 진행중 {activeList.Count}개] ===");
			foreach (var item in allList)
			{
				_appendReceiverLog($"   * 사번:{item.mPeerId}({item.mPeerName}) | chID:{item.mChId} | msgID:{item.mMsgId} ({item.mFileName}) | 상태:{item.mStatus} | 진행률:{item.mProgressPercentage:0.0}% ({item.mCurrentChunkIndex}/{item.mTotalChunks}) | 유효시간:{item.mRemainingValidTimeText}");
			}
		}

		private void BtnPauseReceive_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.PauseReceive(TxtRequestChId.Text.Trim(), TxtRequestMsgId.Text.Trim(), TxtPeerId.Text.Trim());
		}

		private void BtnResumeReceive_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.ResumeReceive(TxtRequestChId.Text.Trim(), TxtRequestMsgId.Text.Trim(), TxtPeerId.Text.Trim());
		}

		private void BtnCancelReceive_Click(object sender, RoutedEventArgs e)
		{
			P2PLib.CancelReceive(TxtRequestChId.Text.Trim(), TxtRequestMsgId.Text.Trim(), TxtPeerId.Text.Trim());
		}

		private void BtnDeleteReceivedFileTest_Click(object sender, RoutedEventArgs e)
		{
			var list = P2PLib.GetRegisteredReceiveList();
			var target = list.Find(x => !string.IsNullOrEmpty(x.mSavedFilePath) && File.Exists(x.mSavedFilePath))
					  ?? list.Find(x => !string.IsNullOrEmpty(x.mPartFilePath) && File.Exists(x.mPartFilePath));

			if (target != null)
			{
				if (!string.IsNullOrEmpty(target.mSavedFilePath) && File.Exists(target.mSavedFilePath))
				{
					File.Delete(target.mSavedFilePath);
				}
				else if (!string.IsNullOrEmpty(target.mPartFilePath) && File.Exists(target.mPartFilePath))
				{
					File.Delete(target.mPartFilePath);
				}
			}
			else
			{
				_appendReceiverLog("[안내] 삭제 테스트할 수신 완료된 파일(또는 중지된 .part 파일)이 없습니다.");
			}
		}

		private void BtnClearReceiverLog_Click(object sender, RoutedEventArgs e)
		{
			TxtReceiverLog.Clear();
		}

		private void Window_Closing(object sender, System.ComponentModel.CancelEventArgs e)
		{
			// Unsubscribe from events when closing the window (app-wide Shutdown runs in App.xaml.cs OnExit)
			P2PLib.OnSenderLog -= _appendSenderLog;
			P2PLib.OnReceiverLog -= _appendReceiverLog;
			P2PLib.OnSendProgress -= _p2pLib_OnSendProgress;
			P2PLib.OnReceiveProgress -= _p2pLib_OnReceiveProgress;
			P2PLib.OnFileMissing -= _p2pLib_OnFileMissing;
		}
	}
}
