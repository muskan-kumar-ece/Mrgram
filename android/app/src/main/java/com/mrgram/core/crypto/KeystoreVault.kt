package com.mrgram.core.crypto

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import android.util.Log
import dagger.hilt.android.qualifiers.ApplicationContext
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec
import javax.inject.Inject
import javax.inject.Singleton

data class VaultSecrets(
    val mnemonic: String,
    val ed25519Priv: ByteArray,
    val x25519Priv: ByteArray,
)

/**
 * Hardware-backed secret vault for MrGram identity material.
 *
 * Android Keystore does not natively store raw Ed25519/X25519 private keys across all
 * API 26-35 devices, so we generate a non-exportable AES-256-GCM master key in Android
 * Keystore (TEE/StrongBox when available) and store encrypted private seeds + mnemonic
 * inside app-private SharedPreferences.
 */
interface SecretVault {
    fun saveSecrets(secrets: VaultSecrets)
    fun loadSecrets(): VaultSecrets?
    fun clear()
}

@Singleton
class KeystoreVault @Inject constructor(
    @ApplicationContext private val context: Context,
) : SecretVault {

    private val prefs by lazy {
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    }

    @Synchronized
    override fun saveSecrets(secrets: VaultSecrets) {
        val key = getOrCreateMasterKey()
        prefs.edit()
            .putString(KEY_MNEMONIC, encrypt(key, secrets.mnemonic.toByteArray(Charsets.UTF_8)))
            .putString(KEY_ED25519_PRIV, encrypt(key, secrets.ed25519Priv))
            .putString(KEY_X25519_PRIV, encrypt(key, secrets.x25519Priv))
            .commit()
    }

    @Synchronized
    override fun loadSecrets(): VaultSecrets? {
        val encMnemonic = prefs.getString(KEY_MNEMONIC, null) ?: return null
        val encEd = prefs.getString(KEY_ED25519_PRIV, null) ?: return null
        val encX = prefs.getString(KEY_X25519_PRIV, null) ?: return null
        return try {
            val key = getOrCreateMasterKey()
            VaultSecrets(
                mnemonic = String(decrypt(key, encMnemonic), Charsets.UTF_8),
                ed25519Priv = decrypt(key, encEd),
                x25519Priv = decrypt(key, encX),
            )
        } catch (e: Exception) {
            Log.w(TAG, "Failed to decrypt secrets from Android Keystore", e)
            null
        }
    }

    @Synchronized
    override fun clear() {
        prefs.edit().clear().commit()
    }

    private fun getOrCreateMasterKey(): SecretKey {
        val ks = KeyStore.getInstance(ANDROID_KEYSTORE).apply { load(null) }
        val existing = ks.getKey(MASTER_KEY_ALIAS, null) as? SecretKey
        if (existing != null) return existing

        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, ANDROID_KEYSTORE)
        val spec = KeyGenParameterSpec.Builder(
            MASTER_KEY_ALIAS,
            KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT,
        )
            .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
            .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
            .setKeySize(256)
            .setRandomizedEncryptionRequired(true)
            .build()
        generator.init(spec)
        return generator.generateKey()
    }

    private fun encrypt(key: SecretKey, plaintext: ByteArray): String {
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.ENCRYPT_MODE, key)
        val iv = cipher.iv
        val ciphertext = cipher.doFinal(plaintext)
        val combined = ByteArray(1 + iv.size + ciphertext.size)
        combined[0] = iv.size.toByte()
        System.arraycopy(iv, 0, combined, 1, iv.size)
        System.arraycopy(ciphertext, 0, combined, 1 + iv.size, ciphertext.size)
        return Base64.encodeToString(combined, Base64.NO_WRAP)
    }

    private fun decrypt(key: SecretKey, encoded: String): ByteArray {
        val combined = Base64.decode(encoded, Base64.NO_WRAP)
        val ivLen = combined[0].toInt() and 0xFF
        val iv = combined.copyOfRange(1, 1 + ivLen)
        val ciphertext = combined.copyOfRange(1 + ivLen, combined.size)
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.DECRYPT_MODE, key, GCMParameterSpec(128, iv))
        return cipher.doFinal(ciphertext)
    }

    companion object {
        private const val TAG = "KeystoreVault"
        private const val ANDROID_KEYSTORE = "AndroidKeyStore"
        private const val MASTER_KEY_ALIAS = "mrgram_vault_master_v1"
        private const val PREFS_NAME = "mrgram_secret_vault"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val KEY_MNEMONIC = "enc_mnemonic"
        private const val KEY_ED25519_PRIV = "enc_ed25519_priv"
        private const val KEY_X25519_PRIV = "enc_x25519_priv"
    }
}
