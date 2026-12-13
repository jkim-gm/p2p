using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

namespace P2PTransferLib
{
    public static class P2PSelfTestRunner
    {
        public static async Task<string> RunEndToEndVerificationAsync()
        {
            string tempRoot = Path.Combine(Path.GetTempPath(), "P2PVerify_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(tempRoot);

            int testP2PPort = 19105;

            var sender = new P2PSenderNode
            {
                ChunkSize = 64 * 1024,
                MaxConcurrentReceivers = 3,
                SpeedLimitKbps = 0
            };

            var receiver = new P2PReceiver();

            try
            {
                sender.StartServer(testP2PPort, "127.0.0.1");

                string srcFile1 = Path.Combine(tempRoot, "FileA.bin");
                string srcFile2 = Path.Combine(tempRoot, "FileB.bin");
                byte[] data1 = new byte[200 * 1024];
                byte[] data2 = new byte[150 * 1024];
                new Random(1).NextBytes(data1);
                new Random(2).NextBytes(data2);
                File.WriteAllBytes(srcFile1, data1);
                File.WriteAllBytes(srcFile2, data2);

                sender.RegisterFile("CH_01", "MSG_001", srcFile1);
                sender.RegisterFile("CH_01", "MSG_002", srcFile2);

                string dlDir = Path.Combine(tempRoot, "Downloads");

                // Concurrently download 2 different files into the same folder using their original filenames (FileA.bin, FileB.bin)
                var t1 = receiver.StartDownloadAsync("127.0.0.1", testP2PPort, "EMP_101", "김철수", "CH_01", "MSG_001", dlDir);
                var t2 = receiver.StartDownloadAsync("127.0.0.1", testP2PPort, "EMP_101", "김철수", "CH_01", "MSG_002", dlDir);

                var items = await Task.WhenAll(t1, t2).ConfigureAwait(false);
                var deadline = DateTime.UtcNow.AddSeconds(15);
                while (DateTime.UtcNow < deadline &&
                       (items[0].mStatus != TransferStatus.Completed || items[1].mStatus != TransferStatus.Completed))
                {
                    await Task.Delay(50).ConfigureAwait(false);
                }

                byte[] recv1 = File.ReadAllBytes(Path.Combine(dlDir, "FileA.bin"));
                byte[] recv2 = File.ReadAllBytes(Path.Combine(dlDir, "FileB.bin"));

                if (!recv1.SequenceEqual(data1) || !recv2.SequenceEqual(data2))
                    throw new InvalidDataException("수신 파일 무결성 불일치");

                return "OK";
            }
            finally
            {
                receiver.Dispose();
                sender.Dispose();
                try { Directory.Delete(tempRoot, true); } catch { }
            }
        }
    }
}
