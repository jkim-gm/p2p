using System;
using System.IO;
using System.Runtime.Serialization.Json;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace P2PTransferLib
{
    /// <summary>
    /// 세션별 일회용 암호화 채널 (.NET Framework 4.6.1 기본 내장 API 전용, 외부 DLL 없음)
    /// 1. 키 교환: ECDH (P-256, ECDiffieHellmanCng)로 매 연결마다 새로운 일회용 공유 비밀키 생성
    /// 2. 암호화: AES-256-CBC (AesCryptoServiceProvider - CPU AES-NI 하드웨어 가속 자동 활용)
    /// 3. 무결성: HMAC-SHA256-128 (Encrypt-then-MAC, 헤더+암호문 전체 인증 및 재전송 공격 차단)
    /// </summary>
    public sealed class P2PCryptoSession : IDisposable
    {
        private const byte DirClientToServer = 0x01;
        private const byte DirServerToClient = 0x02;

        private readonly bool _isServer;

        // 송신용 / 수신용 인스턴스를 분리하여 Full-Duplex(양방향 동시 송수신) 시 락 경합과 스레드 충돌 방지
        private readonly AesCryptoServiceProvider _sendAes;
        private readonly AesCryptoServiceProvider _recvAes;
        private readonly ICryptoTransform _sendIvGen;
        private readonly ICryptoTransform _recvIvGen;
        private readonly HMACSHA256 _sendHmac;
        private readonly HMACSHA256 _recvHmac;

        private long _sendSeq = 0;
        private long _recvSeq = 0;

        private P2PCryptoSession(byte[] sharedSecret, bool isServer)
        {
            _isServer = isServer;

            // 공유 비밀키(32B)에서 용도별 독립 키 3개 파생 (AES-256 키, HMAC 키, IV 생성용 키)
            byte[] aesKey = DeriveSubKey(sharedSecret, "P2P_AES256_ENC_KEY");
            byte[] macKey = DeriveSubKey(sharedSecret, "P2P_HMAC_AUTH_KEY");
            byte[] ivKey = DeriveSubKey(sharedSecret, "P2P_IV_DERIVE_KEY");

            _sendAes = CreateAesProvider(aesKey);
            _recvAes = CreateAesProvider(aesKey);

            // 1블록(16B) AES-ECB 연산으로 패킷별 예측 불가능한 고유 IV를 초고속 생성 (와이어 IV 전송 0바이트)
            using (var ivAes = new AesCryptoServiceProvider { Key = ivKey, Mode = CipherMode.ECB, Padding = PaddingMode.None })
            {
                _sendIvGen = ivAes.CreateEncryptor();
                _recvIvGen = ivAes.CreateEncryptor();
            }

            _sendHmac = new HMACSHA256(macKey);
            _recvHmac = new HMACSHA256(macKey);
        }

        /// <summary>
        /// [클라이언트용] 연결 직후 송신자(서버)와 ECDH 공개키를 1회 교환하여 일회용 암호화 세션을 생성합니다.
        /// </summary>
        public static async Task<P2PCryptoSession> CreateAsClientAsync(Stream stream, CancellationToken ct)
        {
            using (var ecdh = CreateEcdh())
            {
                byte[] clientPubKey = ecdh.PublicKey.ToByteArray();

                // 1. 내 일회용 공개키 전송
                await FrameStreamHelper.WriteFrameAsync(stream, null, P2PCommand.KeyExchange, 0, clientPubKey, 0, clientPubKey.Length, ct).ConfigureAwait(false);

                // 2. 서버의 일회용 공개키 수신
                P2PFrame serverFrame = await FrameStreamHelper.ReadFrameAsync(stream, null, ct).ConfigureAwait(false);
                if (serverFrame == null || serverFrame.Command != P2PCommand.KeyExchange || serverFrame.Payload == null)
                {
                    throw new InvalidDataException("암호화 키 교환(ECDH) 응답이 올바르지 않습니다.");
                }

                // 3. 공유 비밀키 도출 -> AES-256 + HMAC 세션 생성
                using (CngKey serverPubKey = CngKey.Import(serverFrame.Payload, CngKeyBlobFormat.EccPublicBlob))
                {
                    byte[] sharedSecret = ecdh.DeriveKeyMaterial(serverPubKey);
                    return new P2PCryptoSession(sharedSecret, isServer: false);
                }
            }
        }

        /// <summary>
        /// [서버용] 클라이언트 접속 직후 ECDH 공개키를 1회 교환하여 일회용 암호화 세션을 생성합니다.
        /// </summary>
        public static async Task<P2PCryptoSession> CreateAsServerAsync(Stream stream, CancellationToken ct)
        {
            using (var ecdh = CreateEcdh())
            {
                // 1. 클라이언트의 일회용 공개키 수신
                P2PFrame clientFrame = await FrameStreamHelper.ReadFrameAsync(stream, null, ct).ConfigureAwait(false);
                if (clientFrame == null || clientFrame.Command != P2PCommand.KeyExchange || clientFrame.Payload == null)
                {
                    throw new InvalidDataException("클라이언트의 암호화 키 교환(ECDH) 요청이 올바르지 않습니다.");
                }

                // 2. 내 일회용 공개키 응답
                byte[] serverPubKey = ecdh.PublicKey.ToByteArray();
                await FrameStreamHelper.WriteFrameAsync(stream, null, P2PCommand.KeyExchange, 0, serverPubKey, 0, serverPubKey.Length, ct).ConfigureAwait(false);

                // 3. 공유 비밀키 도출 -> AES-256 + HMAC 세션 생성
                using (CngKey clientPubKey = CngKey.Import(clientFrame.Payload, CngKeyBlobFormat.EccPublicBlob))
                {
                    byte[] sharedSecret = ecdh.DeriveKeyMaterial(clientPubKey);
                    return new P2PCryptoSession(sharedSecret, isServer: true);
                }
            }
        }

        /// <summary>
        /// 송신 프레임용: 시퀀스를 1 증가시키고 평문을 AES-256-CBC로 암호화합니다.
        /// </summary>
        internal byte[] EncryptForSend(byte[] plain, int offset, int count, out long seq)
        {
            seq = _sendSeq++;
            if (plain == null || count <= 0)
                return null;

            byte dir = _isServer ? DirServerToClient : DirClientToServer;
            byte[] iv = GenerateFrameIv(_sendIvGen, dir, seq);

            using (var encryptor = _sendAes.CreateEncryptor(_sendAes.Key, iv))
            {
                return encryptor.TransformFinalBlock(plain, offset, count);
            }
        }

        /// <summary>
        /// 수신 프레임용: 시퀀스를 1 증가시키고 암호문을 AES-256-CBC로 복호화합니다.
        /// </summary>
        internal byte[] DecryptFromReceive(byte[] cipher, long seq)
        {
            if (cipher == null || cipher.Length == 0)
                return null;

            byte dir = _isServer ? DirClientToServer : DirServerToClient;
            byte[] iv = GenerateFrameIv(_recvIvGen, dir, seq);

            using (var decryptor = _recvAes.CreateDecryptor(_recvAes.Key, iv))
            {
                return decryptor.TransformFinalBlock(cipher, 0, cipher.Length);
            }
        }

        internal long NextReceiveSequence()
        {
            return _recvSeq++;
        }

        /// <summary>
        /// Encrypt-then-MAC: [방향(1B) + 시퀀스(8B) + 헤더 앞 16B + 암호문] 전체에 대한 16바이트 HMAC 인증 태그 계산
        /// </summary>
        internal byte[] ComputeSendTag(byte[] headerPrefix, byte[] cipherPayload, long seq)
        {
            byte dir = _isServer ? DirServerToClient : DirClientToServer;
            return ComputeTagInternal(_sendHmac, dir, seq, headerPrefix, cipherPayload);
        }

        internal byte[] ComputeReceiveTag(byte[] headerPrefix, byte[] cipherPayload, long seq)
        {
            byte dir = _isServer ? DirClientToServer : DirServerToClient;
            return ComputeTagInternal(_recvHmac, dir, seq, headerPrefix, cipherPayload);
        }

        /// <summary>
        /// 상수 시간(Constant-Time) 인증 태그 비교
        /// </summary>
        internal static bool VerifyTag16(byte[] tagA, int offsetA, byte[] tagB)
        {
            if (tagA == null || tagB == null || tagB.Length < 16 || tagA.Length < offsetA + 16)
                return false;

            int diff = 0;
            for (int i = 0; i < 16; i++)
            {
                diff |= tagA[offsetA + i] ^ tagB[i];
            }
            return diff == 0;
        }

        private static byte[] ComputeTagInternal(HMACSHA256 hmac, byte dir, long seq, byte[] headerPrefix, byte[] cipherPayload)
        {
            int prefixLen = headerPrefix != null ? headerPrefix.Length : 0;
            int cipherLen = cipherPayload != null ? cipherPayload.Length : 0;
            byte[] macInput = new byte[1 + 8 + prefixLen + cipherLen];
            macInput[0] = dir;
            Buffer.BlockCopy(BitConverter.GetBytes(seq), 0, macInput, 1, 8);
            if (prefixLen > 0)
            {
                Buffer.BlockCopy(headerPrefix, 0, macInput, 9, prefixLen);
            }
            if (cipherLen > 0)
            {
                Buffer.BlockCopy(cipherPayload, 0, macInput, 9 + prefixLen, cipherLen);
            }

            byte[] fullHash = hmac.ComputeHash(macInput);
            byte[] tag16 = new byte[16];
            Buffer.BlockCopy(fullHash, 0, tag16, 0, 16);
            return tag16;
        }

        private static byte[] GenerateFrameIv(ICryptoTransform ivGen, byte dir, long seq)
        {
            byte[] nonceBlock = new byte[16];
            nonceBlock[0] = dir;
            Buffer.BlockCopy(BitConverter.GetBytes(seq), 0, nonceBlock, 8, 8);

            byte[] iv = new byte[16];
            ivGen.TransformBlock(nonceBlock, 0, 16, iv, 0);
            return iv;
        }

        private static ECDiffieHellmanCng CreateEcdh()
        {
            return new ECDiffieHellmanCng(256) // NIST P-256 (빠르고 안전)
            {
                KeyDerivationFunction = ECDiffieHellmanKeyDerivationFunction.Hash,
                HashAlgorithm = CngAlgorithm.Sha256
            };
        }

        private static AesCryptoServiceProvider CreateAesProvider(byte[] key32)
        {
            return new AesCryptoServiceProvider
            {
                KeySize = 256,
                Key = key32,
                Mode = CipherMode.CBC,
                Padding = PaddingMode.PKCS7
            };
        }

        private static byte[] DeriveSubKey(byte[] masterSecret, string purposeLabel)
        {
            using (var hmac = new HMACSHA256(masterSecret))
            {
                return hmac.ComputeHash(Encoding.UTF8.GetBytes(purposeLabel));
            }
        }

        public void Dispose()
        {
            try { _sendIvGen?.Dispose(); } catch { }
            try { _recvIvGen?.Dispose(); } catch { }
            try { _sendAes?.Dispose(); } catch { }
            try { _recvAes?.Dispose(); } catch { }
            try { _sendHmac?.Dispose(); } catch { }
            try { _recvHmac?.Dispose(); } catch { }
        }
    }

    /// <summary>
    /// P2P 바이너리 프레임 구조체
    /// [32바이트 고정 정렬 헤더 (16B 메타데이터 + 16B 인증태그 = 16의 배수)]
    /// - [0..1]   (2B) : StartCode     (0x50, 0x32 = "P2")
    /// - [2]      (1B) : Version       (프로토콜 버전, 기본 0x01)
    /// - [3]      (1B) : Flags         (비트 플래그: Encrypted, Compressed, SenderControl 등)
    /// - [4..5]   (2B) : Command       (명령/데이터 구분, ushort)
    /// - [6..7]   (2B) : SubCode       (세부 상태/오류 코드 또는 확장 예약 공간, ushort)
    /// - [8..11]  (4B) : ChunkIndex    (패킷 번호, 4바이트 정렬, 최대 128TB 지원)
    /// - [12..15] (4B) : PayloadLength (암호화된 페이로드 바이트 길이, 4바이트 정렬)
    /// - [16..31] (16B): AuthTag       (HMAC-SHA256-128 인증 태그 - 앞 16B 헤더 전체 및 암호문 위변조 검증)
    /// [가변 페이로드 N Bytes]
    /// - ECDH 키 교환 이후 모든 제어/데이터 페이로드는 AES-256-CBC로 자동 암호화됨
    /// </summary>
    public class P2PFrame
    {
        public byte Version { get; set; }
        public P2PFrameFlags Flags { get; set; }
        public P2PCommand Command { get; set; }
        public ushort SubCode { get; set; }
        public int ChunkIndex { get; set; }
        public byte[] Payload { get; set; }

        public string GetPayloadText()
        {
            if (Payload == null || Payload.Length == 0) return string.Empty;
            return Encoding.UTF8.GetString(Payload);
        }
    }

    /// <summary>
    /// P2P 프로토콜 프레임 입출력 도우미 (32바이트 정렬 헤더 + 자동 AES-256/HMAC-128 처리)
    /// </summary>
    public static class FrameStreamHelper
    {
        public const ushort StartCodeMagic = 0x3250;  // "P2" (0x50, 0x32 Little-Endian)
        public const byte ProtocolVersion = 0x01;     // 프로토콜 버전 v1
        public const int HeaderPrefixSize = 16;       // 2B StartCode + 1B Version + 1B Flags + 2B Command + 2B SubCode + 4B ChunkIndex + 4B PayloadLen
        public const int AuthTagSize = 16;            // 16B HMAC-SHA256-128 인증 태그
        public const int HeaderSize = HeaderPrefixSize + AuthTagSize; // 총 32 Bytes (16의 배수)

        public static string SerializeJson<T>(T obj)
        {
            if (obj == null) return string.Empty;
            var serializer = new DataContractJsonSerializer(typeof(T));
            using (var ms = new MemoryStream())
            {
                serializer.WriteObject(ms, obj);
                return Encoding.UTF8.GetString(ms.ToArray());
            }
        }

        public static T DeserializeJson<T>(string json)
        {
            if (string.IsNullOrWhiteSpace(json)) return default(T);
            var serializer = new DataContractJsonSerializer(typeof(T));
            byte[] bytes = Encoding.UTF8.GetBytes(json);
            using (var ms = new MemoryStream(bytes))
            {
                return (T)serializer.ReadObject(ms);
            }
        }

        /// <summary>
        /// 텍스트 페이로드를 가진 제어 명령 프레임을 전송합니다. (crypto가 있으면 자동 AES-256 + HMAC 적용)
        /// </summary>
        public static Task WriteControlFrameAsync(
            Stream stream, P2PCryptoSession crypto, P2PCommand cmd, int chunkIndex, string textPayload, CancellationToken ct,
            P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
        {
            byte[] plain = string.IsNullOrEmpty(textPayload) ? null : Encoding.UTF8.GetBytes(textPayload);
            int len = plain != null ? plain.Length : 0;
            return WriteFrameAsync(stream, crypto, cmd, chunkIndex, plain, 0, len, ct, flags, subCode);
        }

        /// <summary>
        /// 32바이트 정렬 헤더로 프레임을 암호화/인증하여 단일 WriteAsync로 전송합니다.
        /// (crypto가 null이면 평문 전송 - 최초 ECDH KeyExchange 프레임 전용)
        /// </summary>
        public static async Task WriteFrameAsync(
            Stream stream, P2PCryptoSession crypto, P2PCommand cmd, int chunkIndex, byte[] payload, int payloadOffset, int payloadLen, CancellationToken ct,
            P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
        {
            if (payload == null || payloadLen < 0) payloadLen = 0;

            byte[] wirePayload = null;
            long seq = 0;

            if (crypto != null)
            {
                flags |= P2PFrameFlags.Encrypted;
                // AES-256 전체 암호화 (사용자 이름, 파일명, 64KB 파일 데이터 모두 동일 처리)
                wirePayload = crypto.EncryptForSend(payload, payloadOffset, payloadLen, out seq);
            }
            else if (payloadLen > 0)
            {
                wirePayload = new byte[payloadLen];
                Buffer.BlockCopy(payload, payloadOffset, wirePayload, 0, payloadLen);
            }

            int wireLen = wirePayload != null ? wirePayload.Length : 0;
            byte[] packet = new byte[HeaderSize + wireLen];

            // [0..1]   StartCode ("P2")
            Buffer.BlockCopy(BitConverter.GetBytes(StartCodeMagic), 0, packet, 0, 2);
            // [2]      Version (0x01)
            packet[2] = ProtocolVersion;
            // [3]      Flags
            packet[3] = (byte)flags;
            // [4..5]   Command (ushort)
            Buffer.BlockCopy(BitConverter.GetBytes((ushort)cmd), 0, packet, 4, 2);
            // [6..7]   SubCode (ushort)
            Buffer.BlockCopy(BitConverter.GetBytes(subCode), 0, packet, 6, 2);
            // [8..11]  ChunkIndex (int, 4바이트 정렬)
            Buffer.BlockCopy(BitConverter.GetBytes(chunkIndex), 0, packet, 8, 4);
            // [12..15] PayloadLength (int, 4바이트 정렬)
            Buffer.BlockCopy(BitConverter.GetBytes(wireLen), 0, packet, 12, 4);

            // [16..31] HMAC-SHA256-128 인증 태그 (Encrypt-then-MAC, 앞 16B 헤더 전체 + 암호문 인증)
            if (crypto != null)
            {
                byte[] headerPrefix16 = new byte[HeaderPrefixSize];
                Buffer.BlockCopy(packet, 0, headerPrefix16, 0, HeaderPrefixSize);
                byte[] tag16 = crypto.ComputeSendTag(headerPrefix16, wirePayload, seq);
                Buffer.BlockCopy(tag16, 0, packet, HeaderPrefixSize, AuthTagSize);
            }

            if (wireLen > 0)
            {
                Buffer.BlockCopy(wirePayload, 0, packet, HeaderSize, wireLen);
            }

            await stream.WriteAsync(packet, 0, packet.Length, ct).ConfigureAwait(false);
        }

        /// <summary>
        /// 스트림에서 32바이트 헤더와 페이로드를 읽고, 버전 및 HMAC 무결성 검증 후 AES-256 복호화하여 반환합니다.
        /// </summary>
        public static async Task<P2PFrame> ReadFrameAsync(Stream stream, P2PCryptoSession crypto, CancellationToken ct)
        {
            byte[] header = await ReadExactAsync(stream, HeaderSize, ct).ConfigureAwait(false);
            if (header == null) return null;

            // 1. 스타트 코드("P2") 및 프로토콜 버전 검증
            ushort startCode = BitConverter.ToUInt16(header, 0);
            if (startCode != StartCodeMagic)
            {
                throw new InvalidDataException($"잘못된 패킷 스타트 코드(0x{startCode:X4})가 감지되었습니다.");
            }

            byte version = header[2];
            if (version != ProtocolVersion)
            {
                throw new InvalidDataException($"지원하지 않는 프로토콜 버전(v{version})입니다. 기대 버전: v{ProtocolVersion}");
            }

            P2PFrameFlags flags = (P2PFrameFlags)header[3];
            P2PCommand cmd = (P2PCommand)BitConverter.ToUInt16(header, 4);
            ushort subCode = BitConverter.ToUInt16(header, 6);
            int chunkIndex = BitConverter.ToInt32(header, 8);
            int wireLen = BitConverter.ToInt32(header, 12);

            if (wireLen < 0 || wireLen > 16 * 1024 * 1024)
            {
                throw new InvalidDataException($"비정상적인 패킷 페이로드 길이({wireLen} Bytes)가 감지되었습니다.");
            }

            // 2. 페이로드 읽기
            byte[] wirePayload = null;
            if (wireLen > 0)
            {
                wirePayload = await ReadExactAsync(stream, wireLen, ct).ConfigureAwait(false);
                if (wirePayload == null) return null;
            }

            // 3. HMAC-SHA256-128 무결성 검증 -> AES-256 복호화
            byte[] plainPayload = wirePayload;
            if (crypto != null)
            {
                long seq = crypto.NextReceiveSequence();
                byte[] headerPrefix16 = new byte[HeaderPrefixSize];
                Buffer.BlockCopy(header, 0, headerPrefix16, 0, HeaderPrefixSize);
                byte[] expectedTag16 = crypto.ComputeReceiveTag(headerPrefix16, wirePayload, seq);

                if (!P2PCryptoSession.VerifyTag16(header, HeaderPrefixSize, expectedTag16))
                {
                    throw new InvalidDataException($"패킷 #{chunkIndex} ({cmd}) 무결성(HMAC-SHA256) 검증 실패! 데이터 위변조 또는 손상이 감지되었습니다.");
                }

                plainPayload = crypto.DecryptFromReceive(wirePayload, seq);
            }

            return new P2PFrame
            {
                Version = version,
                Flags = flags,
                Command = cmd,
                SubCode = subCode,
                ChunkIndex = chunkIndex,
                Payload = plainPayload
            };
        }

        public static async Task<byte[]> ReadExactAsync(Stream stream, int count, CancellationToken ct)
        {
            byte[] buffer = new byte[count];
            int offset = 0;
            while (offset < count)
            {
                int read = await stream.ReadAsync(buffer, offset, count - offset, ct).ConfigureAwait(false);
                if (read == 0) return null;
                offset += read;
            }
            return buffer;
        }
    }
}
