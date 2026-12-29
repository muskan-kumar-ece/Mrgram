# MrGram R8 / ProGuard Release Rules (`1.0.0-rc1`)

# Keep protocol wire models and Room entities/DAOs intact
-keep class com.mrgram.core.protocol.** { *; }
-keep class com.mrgram.data.local.entities.** { *; }
-keep class * extends androidx.room.RoomDatabase
-keep @androidx.room.Dao interface * { *; }

# Keep Hilt ViewModels & injected components
-keepclassmembers class * extends androidx.lifecycle.ViewModel {
    <init>(...);
}
-keep @dagger.hilt.android.lifecycle.HiltViewModel class * { *; }
-keep class dagger.hilt.** { *; }

# BouncyCastle Pure-Java Crypto (`Ed25519`, `X25519`, `BLAKE3`, `XChaCha20-Poly1305`)
-keep class org.bouncycastle.** { *; }
-dontwarn org.bouncycastle.**
-dontwarn javax.naming.**

# Offline QR & CameraX
-keep class com.google.zxing.** { *; }
-keep class androidx.camera.** { *; }

# Kotlin Metadata, Coroutines, & Readable Release Stack Traces
-keepattributes SourceFile,LineNumberTable,*Annotation*,Signature,InnerClasses,EnclosingMethod
-renamesourcefileattribute SourceFile
-keep class kotlin.Metadata { *; }
-dontwarn sun.misc.Unsafe
-dontwarn java.lang.invoke.StringConcatFactory
