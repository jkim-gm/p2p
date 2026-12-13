using System;
using System.IO;
using System.Runtime.Serialization.Json;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace P2PTransferLib
{
	//--------------------------------------------------------------------------
	// P2P CRYPTO
	// New Key for every exchange: ECDH (P-256, ECDiffieHellmanCng)
	// Encryption: AES-256-CBC (AesCryptoServiceProvider - CPU AES-NI)
	// Integrity: HMAC-SHA256-128 (Encrypt-then-MAC)
	public sealed class P2PCryptoSession : IDisposable
	{
		private const byte _dirClientToServer = 0x01;
		private const byte _dirServerToClient = 0x02;
		private readonly bool _isServer;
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

			byte[] aesKey = _deriveSubKey(sharedSecret, "P2P_AES256_ENC_KEY");
			byte[] macKey = _deriveSubKey(sharedSecret, "P2P_HMAC_AUTH_KEY");
			byte[] ivKey = _deriveSubKey(sharedSecret, "P2P_IV_DERIVE_KEY");

			_sendAes = _createAesProvider(aesKey);
			_recvAes = _createAesProvider(aesKey);

			// 1 Block(16B) AES-ECB Operation to generate a unique unpredictable IV per packet
			using (var ivAes = new AesCryptoServiceProvider { Key = ivKey, Mode = CipherMode.ECB, Padding = PaddingMode.None })
			{
				_sendIvGen = ivAes.CreateEncryptor();
				_recvIvGen = ivAes.CreateEncryptor();
			}

			_sendHmac = new HMACSHA256(macKey);
			_recvHmac = new HMACSHA256(macKey);
		}

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private static byte[] _computeTagInternal(HMACSHA256 hmac, byte dir, long seq, byte[] headerPrefix, byte[] cipherPayload)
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

		private static byte[] _generateFrameIv(ICryptoTransform ivGen, byte dir, long seq)
		{
			byte[] nonceBlock = new byte[16];
			nonceBlock[0] = dir;
			Buffer.BlockCopy(BitConverter.GetBytes(seq), 0, nonceBlock, 8, 8);

			byte[] iv = new byte[16];
			ivGen.TransformBlock(nonceBlock, 0, 16, iv, 0);
			return iv;
		}

		private static ECDiffieHellmanCng _createEcdh()
		{
			return new ECDiffieHellmanCng(256) // NIST P-256 (fast and secure)
			{
				KeyDerivationFunction = ECDiffieHellmanKeyDerivationFunction.Hash,
				HashAlgorithm = CngAlgorithm.Sha256
			};
		}

		private static AesCryptoServiceProvider _createAesProvider(byte[] key32)
		{
			return new AesCryptoServiceProvider
			{
				KeySize = 256,
				Key = key32,
				Mode = CipherMode.CBC,
				Padding = PaddingMode.PKCS7
			};
		}

		private static byte[] _deriveSubKey(byte[] masterSecret, string purposeLabel)
		{
			using (var hmac = new HMACSHA256(masterSecret))
			{
				return hmac.ComputeHash(Encoding.UTF8.GetBytes(purposeLabel));
			}
		}

		// Encrypts plain-text with AES-256-CBC.
		internal byte[] EncryptForSend(byte[] plain, int offset, int count, out long seq)
		{
			seq = _sendSeq++;
			if (plain == null || count <= 0)
				return null;

			byte dir = _isServer ? _dirServerToClient : _dirClientToServer;
			byte[] iv = _generateFrameIv(_sendIvGen, dir, seq);

			using (var encryptor = _sendAes.CreateEncryptor(_sendAes.Key, iv))
			{
				return encryptor.TransformFinalBlock(plain, offset, count);
			}
		}

		// Decrypts cipher-text with AES-256-CBC.
		internal byte[] DecryptFromReceive(byte[] cipher, long seq)
		{
			if (cipher == null || cipher.Length == 0)
				return null;

			byte dir = _isServer ? _dirClientToServer : _dirServerToClient;
			byte[] iv = _generateFrameIv(_recvIvGen, dir, seq);

			using (var decryptor = _recvAes.CreateDecryptor(_recvAes.Key, iv))
			{
				return decryptor.TransformFinalBlock(cipher, 0, cipher.Length);
			}
		}

		internal long NextReceiveSequence()
		{
			return _recvSeq++;
		}

		// Encrypt-then-MAC: 16-byte HMAC tag [Direction(1B) + Sequence(8B) + HeaderPrefix(16B) + Ciphertext].
		internal byte[] ComputeSendTag(byte[] headerPrefix, byte[] cipherPayload, long seq)
		{
			byte dir = _isServer ? _dirServerToClient : _dirClientToServer;
			return _computeTagInternal(_sendHmac, dir, seq, headerPrefix, cipherPayload);
		}

		internal byte[] ComputeReceiveTag(byte[] headerPrefix, byte[] cipherPayload, long seq)
		{
			byte dir = _isServer ? _dirClientToServer : _dirServerToClient;
			return _computeTagInternal(_recvHmac, dir, seq, headerPrefix, cipherPayload);
		}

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

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
		// [Client] After connection, an ECDH public key is exchanged once with the server (one-time encrypted session).
		public static async Task<P2PCryptoSession> CreateAsClientAsync(Stream stream, CancellationToken ct)
		{
			using (var ecdh = _createEcdh())
			{
				byte[] clientPubKey = ecdh.PublicKey.ToByteArray();

				// Send receiver's public key
				await FrameStreamHelper.WriteFrameAsync(stream, null, P2PCmd.KeyExchange, 0, clientPubKey, 0, clientPubKey.Length, ct).ConfigureAwait(false);

				// Receive server's public key
				P2PFrame serverFrame = await FrameStreamHelper.ReadFrameAsync(stream, null, ct).ConfigureAwait(false);
				if (serverFrame == null || serverFrame.mCommand != P2PCmd.KeyExchange || serverFrame.mPayload == null)
				{
					throw new InvalidDataException("Invalid ECDH key exchange response from server.");
				}

				// Derive shared secret -> create AES-256 + HMAC session
				using (CngKey serverPubKey = CngKey.Import(serverFrame.mPayload, CngKeyBlobFormat.EccPublicBlob))
				{
					byte[] sharedSecret = ecdh.DeriveKeyMaterial(serverPubKey);
					return new P2PCryptoSession(sharedSecret, isServer: false);
				}
			}
		}

		// [Server] Exchanges ECDH public keys once (one-time encrypted session).
		public static async Task<P2PCryptoSession> CreateAsServerAsync(Stream stream, CancellationToken ct)
		{
			using (var ecdh = _createEcdh())
			{
				// Receive client ephemeral public key
				P2PFrame clientFrame = await FrameStreamHelper.ReadFrameAsync(stream, null, ct).ConfigureAwait(false);
				if (clientFrame == null || clientFrame.mCommand != P2PCmd.KeyExchange || clientFrame.mPayload == null)
				{
					throw new InvalidDataException("Invalid ECDH key exchange request from client.");
				}

				// Send server ephemeral public key
				byte[] serverPubKey = ecdh.PublicKey.ToByteArray();
				await FrameStreamHelper.WriteFrameAsync(stream, null, P2PCmd.KeyExchange, 0, serverPubKey, 0, serverPubKey.Length, ct).ConfigureAwait(false);

				// Derive shared secret -> create AES-256 + HMAC session
				using (CngKey clientPubKey = CngKey.Import(clientFrame.mPayload, CngKeyBlobFormat.EccPublicBlob))
				{
					byte[] sharedSecret = ecdh.DeriveKeyMaterial(clientPubKey);
					return new P2PCryptoSession(sharedSecret, isServer: true);
				}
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

	//--------------------------------------------------------------------------
	// P2P FRAME STRUCTURE [32 bytes]
	// - [0..1]   (2B) : StartCode     (0x50, 0x32 = "P2")
	// - [2]      (1B) : Version       (version, 0x01)
	// - [3]      (1B) : Flags         (bit flags: Encrypted/Compressed/SenderControl etc.)
	// - [4..5]   (2B) : Command       (command/data)
	// - [6..7]   (2B) : SubCode       (reserved)
	// - [8..11]  (4B) : ChunkIndex    (packet number, 4-byte aligned, up to 128TB)
	// - [12..15] (4B) : PayloadLength (encrypted payload length, 4-byte aligned)
	// - [16..31] (16B): AuthTag       (HMAC-SHA256-128 verification tag)
	// - [Payload N Bytes]
	public class P2PFrame
	{
		public byte mVersion { get; set; }
		public P2PFrameFlags mFlags { get; set; }
		public P2PCmd mCommand { get; set; }
		public ushort mSubCode { get; set; }
		public int mChunkIndex { get; set; }
		public byte[] mPayload { get; set; }

		public string GetPayloadText()
		{
			if (mPayload == null || mPayload.Length == 0)
			{
				return string.Empty;
			}
			return Encoding.UTF8.GetString(mPayload);
		}
	}

	// P2P Frame (32-byte aligned header + automatic AES-256/HMAC-128).
	public static class FrameStreamHelper
	{
		private const ushort _startCodeMagic = 0x3250; // "P2" (0x50, 0x32 Little-Endian)
		private const byte _protocolVersion = 0x01;    // Protocol version v1
		private const int _headerPrefixSize = 16;      // 2B StartCode + 1B Version + 1B Flags + 2B Command + 2B SubCode + 4B ChunkIndex + 4B PayloadLen
		private const int _authTagSize = 16;           // 16B HMAC-SHA256-128 authentication tag

		public const int HeaderSize = _headerPrefixSize + _authTagSize; // Total 32 Bytes (multiple of 16)

		//----------------------------------------------------------------------------
		// LOCAL FUNCTIONS
		private static async Task<byte[]> _readExactAsync(Stream stream, int count, CancellationToken ct)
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

		//----------------------------------------------------------------------------
		// PUBLIC FUNCTIONS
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

		// Sends a control command frame with a UTF-8 text payload (applies AES-256 + HMAC automatically when crypto is provided).
		public static Task WriteControlFrameAsync(
			Stream stream, P2PCryptoSession crypto, P2PCmd cmd, int chunkIndex, string textPayload, CancellationToken ct,
			P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
		{
			byte[] plain = string.IsNullOrEmpty(textPayload) ? null : Encoding.UTF8.GetBytes(textPayload);
			int len = plain != null ? plain.Length : 0;
			return WriteFrameAsync(stream, crypto, cmd, chunkIndex, plain, 0, len, ct, flags, subCode);
		}

		// Encrypts and authenticates a frame with the 32-byte aligned header
		public static async Task WriteFrameAsync(
			Stream stream, P2PCryptoSession crypto, P2PCmd cmd, int chunkIndex, byte[] payload, int payloadOffset, int payloadLen, CancellationToken ct,
			P2PFrameFlags flags = P2PFrameFlags.None, ushort subCode = 0)
		{
			if (payload == null || payloadLen < 0) payloadLen = 0;

			byte[] wirePayload = null;
			long seq = 0;

			if (crypto != null)
			{
				flags |= P2PFrameFlags.Encrypted;
				// Full AES-256 encryption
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
			Buffer.BlockCopy(BitConverter.GetBytes(_startCodeMagic), 0, packet, 0, 2);
			// [2]      Version (0x01)
			packet[2] = _protocolVersion;
			// [3]      Flags
			packet[3] = (byte)flags;
			// [4..5]   Command (ushort)
			Buffer.BlockCopy(BitConverter.GetBytes((ushort)cmd), 0, packet, 4, 2);
			// [6..7]   SubCode (ushort)
			Buffer.BlockCopy(BitConverter.GetBytes(subCode), 0, packet, 6, 2);
			// [8..11]  ChunkIndex (int, 4-byte aligned)
			Buffer.BlockCopy(BitConverter.GetBytes(chunkIndex), 0, packet, 8, 4);
			// [12..15] PayloadLength (int, 4-byte aligned)
			Buffer.BlockCopy(BitConverter.GetBytes(wireLen), 0, packet, 12, 4);

			// [16..31] HMAC-SHA256-128 auth tag (Encrypt-then-MAC over 16B header prefix + ciphertext)
			if (crypto != null)
			{
				byte[] headerPrefix16 = new byte[_headerPrefixSize];
				Buffer.BlockCopy(packet, 0, headerPrefix16, 0, _headerPrefixSize);
				byte[] tag16 = crypto.ComputeSendTag(headerPrefix16, wirePayload, seq);
				Buffer.BlockCopy(tag16, 0, packet, _headerPrefixSize, _authTagSize);
			}

			if (wireLen > 0)
			{
				Buffer.BlockCopy(wirePayload, 0, packet, HeaderSize, wireLen);
			}

			await stream.WriteAsync(packet, 0, packet.Length, ct).ConfigureAwait(false);
		}

		// Reads a 32-byte header and payload and decrypts with AES-256.
		public static async Task<P2PFrame> ReadFrameAsync(Stream stream, P2PCryptoSession crypto, CancellationToken ct)
		{
			byte[] header = await _readExactAsync(stream, HeaderSize, ct).ConfigureAwait(false);
			if (header == null) return null;

			// Validate start code ("P2") and protocol version
			ushort startCode = BitConverter.ToUInt16(header, 0);
			if (startCode != _startCodeMagic)
			{
				throw new InvalidDataException($"Invalid start code (0x{startCode:X4}).");
			}

			byte version = header[2];
			if (version != _protocolVersion)
			{
				throw new InvalidDataException($"Unsupported version (v{version}).");
			}

			P2PFrameFlags flags = (P2PFrameFlags)header[3];
			P2PCmd cmd = (P2PCmd)BitConverter.ToUInt16(header, 4);
			ushort subCode = BitConverter.ToUInt16(header, 6);
			int chunkIndex = BitConverter.ToInt32(header, 8);
			int wireLen = BitConverter.ToInt32(header, 12);

			if (wireLen < 0 || wireLen > 16 * 1024 * 1024)
			{
				throw new InvalidDataException($"Abnormal payload length ({wireLen} bytes).");
			}

			// Read payload
			byte[] wirePayload = null;
			if (wireLen > 0)
			{
				wirePayload = await _readExactAsync(stream, wireLen, ct).ConfigureAwait(false);
				if (wirePayload == null) return null;
			}

			// Verify HMAC-SHA256-128 integrity -> AES-256 decrypt
			byte[] plainPayload = wirePayload;
			if (crypto != null)
			{
				long seq = crypto.NextReceiveSequence();
				byte[] headerPrefix16 = new byte[_headerPrefixSize];
				Buffer.BlockCopy(header, 0, headerPrefix16, 0, _headerPrefixSize);
				byte[] expectedTag16 = crypto.ComputeReceiveTag(headerPrefix16, wirePayload, seq);

				if (!P2PCryptoSession.VerifyTag16(header, _headerPrefixSize, expectedTag16))
				{
					throw new InvalidDataException($"Packet #{chunkIndex} ({cmd}) (HMAC-SHA256) verification failed!");
				}

				plainPayload = crypto.DecryptFromReceive(wirePayload, seq);
			}

			return new P2PFrame
			{
				mVersion = version,
				mFlags = flags,
				mCommand = cmd,
				mSubCode = subCode,
				mChunkIndex = chunkIndex,
				mPayload = plainPayload
			};
		}
	}
}
