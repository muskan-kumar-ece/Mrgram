package com.mrgram.data.repo

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.QrContactPayload
import com.mrgram.data.local.dao.IdentityDao
import com.mrgram.data.local.entities.IdentityEntity
import kotlinx.coroutines.flow.Flow
import javax.inject.Inject
import javax.inject.Singleton

@Singleton
class IdentityRepository @Inject constructor(
    private val identityDao: IdentityDao,
    private val secretVault: SecretVault,
) {
    fun observeIdentity(): Flow<IdentityEntity?> = identityDao.observeIdentity()

    suspend fun getIdentity(): IdentityEntity? = identityDao.getIdentity()

    suspend fun createIdentity(
        displayName: String,
        handle: String? = null,
        mnemonic: String = MnemonicHelper.generate12WordMnemonic(),
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): IdentityEntity {
        val cleanName = displayName.trim()
        require(cleanName.length in 2..32) { "Display name must be 2–32 characters" }
        val cleanHandle = handle?.trim()?.trimStart('@')?.takeIf { it.isNotEmpty() }

        val derived = CryptoManager.deriveIdentityFromMnemonic(mnemonic)
        secretVault.saveSecrets(
            VaultSecrets(
                mnemonic = derived.mnemonic,
                ed25519Priv = derived.ed25519Priv,
                x25519Priv = derived.x25519Priv,
            )
        )
        val entity = IdentityEntity(
            singletonId = 1,
            uid = HexUtils.toHex(derived.uid),
            displayName = cleanName,
            handle = cleanHandle,
            ed25519Pub = HexUtils.toHex(derived.ed25519Pub),
            x25519Pub = HexUtils.toHex(derived.x25519Pub),
            fingerprint = derived.fingerprint,
            createdAt = nowEpochSec,
            backupConfirmed = false,
        )
        identityDao.upsert(entity)
        return entity
    }

    suspend fun restoreIdentity(
        mnemonic: String,
        displayName: String,
        handle: String? = null,
        nowEpochSec: Long = System.currentTimeMillis() / 1000L,
    ): IdentityEntity {
        require(MnemonicHelper.validate(mnemonic)) { "Invalid 12-word recovery phrase or checksum" }
        val restored = createIdentity(displayName, handle, mnemonic, nowEpochSec)
        identityDao.setBackupConfirmed(true)
        return restored.copy(backupConfirmed = true)
    }

    suspend fun getBackupMnemonic(): String? = secretVault.loadSecrets()?.mnemonic

    suspend fun confirmBackup() {
        identityDao.setBackupConfirmed(true)
    }

    suspend fun updateHandle(handle: String) {
        val clean = handle.trim().trimStart('@').lowercase()
        if (clean.isNotEmpty()) {
            identityDao.updateHandle(clean)
        }
    }

    suspend fun buildSignedQrUri(): String {
        val identity = identityDao.getIdentity() ?: error("Identity not created yet")
        val secrets = secretVault.loadSecrets() ?: error("Private keys missing from vault")
        val uidBytes = HexUtils.fromHex(identity.uid)
        val edPub = HexUtils.fromHex(identity.ed25519Pub)
        val xPub = HexUtils.fromHex(identity.x25519Pub)
        val unsigned = CborCodec.encodeQrContactUnsigned(
            v = MrGramPacket.PROTOCOL_VERSION,
            uid = uidBytes,
            name = identity.displayName,
            ed25519Pub = edPub,
            x25519Pub = xPub,
        )
        val sig = CryptoManager.signEd25519(secrets.ed25519Priv, unsigned)
        return CborCodec.encodeQrUri(
            QrContactPayload(
                v = MrGramPacket.PROTOCOL_VERSION,
                uid = uidBytes,
                name = identity.displayName,
                ed25519Pub = edPub,
                x25519Pub = xPub,
                sig = sig,
            )
        )
    }

    fun getVaultSecrets(): VaultSecrets? = secretVault.loadSecrets()
}
