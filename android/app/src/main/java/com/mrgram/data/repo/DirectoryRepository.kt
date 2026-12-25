package com.mrgram.data.repo

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.daemon.cloud.DirectoryProfile
import com.mrgram.data.local.dao.ContactDao
import com.mrgram.data.local.entities.ContactEntity
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class DirectoryRepository @Inject constructor(
    private val cloudRelayClient: CloudRelayClient,
    private val bridgeRepository: BridgeRepository,
    private val identityRepository: IdentityRepository,
    private val contactDao: ContactDao,
) {
    suspend fun registerMyHandle(handle: String): Result<DirectoryProfile> {
        val url = bridgeRepository.getConfig().serverUrl
        return cloudRelayClient.registerDirectory(url, handle)
    }

    suspend fun lookupAndAddContact(
        handle: String,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): Result<ContactEntity> {
        val myIdentity = identityRepository.getIdentity()
            ?: return Result.failure(IllegalStateException("Create your offline identity first."))
        val mySecrets = identityRepository.getVaultSecrets()
            ?: return Result.failure(IllegalStateException("Local private keys unavailable."))

        val serverUrl = bridgeRepository.getConfig().serverUrl
        val profile = cloudRelayClient.lookupDirectoryByHandle(serverUrl, handle)
            .getOrElse { return Result.failure(it) }

        return runCatching {
            val edPub = HexUtils.fromHex(profile.ed25519Pub)
            val xPub = HexUtils.fromHex(profile.x25519Pub)
            val expectedUid = HexUtils.toHex(CryptoManager.blake3(edPub, 16))
            val expectedToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(edPub))
            require(profile.uid.equals(expectedUid, ignoreCase = true)) {
                "Server directory identity mismatch (UID)"
            }
            require(profile.serverRoutingToken.equals(expectedToken, ignoreCase = true)) {
                "Server directory token mismatch"
            }
            require(expectedUid != myIdentity.uid) { "That is your own handle." }

            val sharedSecret = CryptoManager.deriveSharedRendezvousSecret(
                myX25519Priv = mySecrets.x25519Priv,
                peerX25519Pub = xPub,
                myUid = HexUtils.fromHex(myIdentity.uid),
                peerUid = HexUtils.fromHex(expectedUid),
            )
            val cleanName = ChatRepository.sanitizeDisplayName(profile.displayName)
                .ifEmpty { "@${profile.handle}" }
            val entity = ContactEntity(
                userId = expectedUid,
                displayName = cleanName,
                handle = profile.handle,
                ed25519Pub = profile.ed25519Pub,
                x25519Pub = profile.x25519Pub,
                sharedRendezvousSecret = HexUtils.toHex(sharedSecret),
                serverRoutingToken = expectedToken,
                verifiedViaQr = false,
                addedAt = nowEpochSec,
            )
            contactDao.upsert(entity)
            entity
        }
    }
}
