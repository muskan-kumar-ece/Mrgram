import java.util.Properties

plugins {
    alias(libs.plugins.android.application)
    alias(libs.plugins.kotlin.android)
    alias(libs.plugins.kotlin.compose)
    alias(libs.plugins.ksp)
    alias(libs.plugins.hilt)
    alias(libs.plugins.room)
    alias(libs.plugins.google.services)
}

android {
    namespace = "com.mrgram"
    compileSdk = 35

    defaultConfig {
        applicationId = "com.mrgram"
        minSdk = 26
        targetSdk = 35
        versionCode = 10
        versionName = "1.0.0-rc2"

        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }

    val keystorePropsFile = rootProject.file("keystore.properties")
    val keystoreProps = Properties().apply {
        if (keystorePropsFile.isFile) {
            keystorePropsFile.inputStream().use { load(it) }
        }
    }
    val releaseStorePath = System.getenv("MRGRAM_KEYSTORE_PATH")?.trim()?.takeIf { it.isNotEmpty() }
        ?: keystoreProps.getProperty("storeFile")?.trim()?.takeIf { it.isNotEmpty() }
    val releaseStorePassword = System.getenv("MRGRAM_KEYSTORE_PASSWORD")?.takeIf { it.isNotEmpty() }
        ?: keystoreProps.getProperty("storePassword")?.takeIf { it.isNotEmpty() }
    val releaseKeyAlias = System.getenv("MRGRAM_KEY_ALIAS")?.trim()?.takeIf { it.isNotEmpty() }
        ?: keystoreProps.getProperty("keyAlias")?.trim()?.takeIf { it.isNotEmpty() }
    val releaseKeyPassword = System.getenv("MRGRAM_KEY_PASSWORD")?.takeIf { it.isNotEmpty() }
        ?: keystoreProps.getProperty("keyPassword")?.takeIf { it.isNotEmpty() }
    val releaseStoreFile = releaseStorePath?.let { path ->
        file(path).takeIf { it.isFile } ?: rootProject.file(path).takeIf { it.isFile }
    }
    val anySigningConfigured = keystorePropsFile.isFile ||
        releaseStorePath != null ||
        releaseStorePassword != null ||
        releaseKeyAlias != null ||
        releaseKeyPassword != null
    if (anySigningConfigured) {
        if (releaseStorePath == null || releaseStorePassword == null || releaseKeyAlias == null || releaseKeyPassword == null) {
            throw GradleException(
                "Incomplete release signing configuration: supply MRGRAM_KEYSTORE_PATH/PASSWORD/ALIAS/KEY_PASSWORD or all fields in android/keystore.properties."
            )
        }
        if (releaseStoreFile == null) {
            throw GradleException("Release keystore file not found at '$releaseStorePath'.")
        }
    }
    val hasReleaseSigning = anySigningConfigured && releaseStoreFile != null

    signingConfigs {
        if (hasReleaseSigning) {
            create("release") {
                storeFile = releaseStoreFile
                storePassword = releaseStorePassword
                keyAlias = releaseKeyAlias
                keyPassword = releaseKeyPassword
            }
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = true
            isShrinkResources = true
            if (hasReleaseSigning) {
                signingConfig = signingConfigs.getByName("release")
            }
            proguardFiles(
                getDefaultProguardFile("proguard-android-optimize.txt"),
                "proguard-rules.pro"
            )
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    buildFeatures {
        compose = true
        buildConfig = true
    }

    room {
        schemaDirectory("$projectDir/schemas")
    }

    testOptions {
        unitTests {
            isIncludeAndroidResources = true
            isReturnDefaultValues = true
        }
    }

    lint {
        checkReleaseBuilds = !gradle.startParameter.isOffline
    }

    sourceSets {
        // Expose shared cross-platform test-vectors/ directly to JVM unit tests.
        getByName("test").resources.srcDirs(file("../../test-vectors"))
    }

    packaging {
        resources {
            excludes += "/META-INF/{AL2.0,LGPL2.1}"
            excludes += "/META-INF/versions/9/OSGI-INF/MANIFEST.MF"
        }
    }
}

dependencies {
    implementation(libs.androidx.core.ktx)
    implementation(libs.androidx.activity.compose)
    implementation(libs.androidx.lifecycle.runtime.ktx)
    implementation(libs.androidx.lifecycle.runtime.compose)
    implementation(libs.androidx.lifecycle.viewmodel.compose)
    implementation(libs.androidx.navigation.compose)

    implementation(platform(libs.androidx.compose.bom))
    implementation(libs.androidx.compose.ui)
    implementation(libs.androidx.compose.ui.graphics)
    implementation(libs.androidx.compose.ui.tooling.preview)
    implementation(libs.androidx.compose.material3)
    implementation(libs.androidx.compose.material.icons.extended)
    debugImplementation(libs.androidx.compose.ui.tooling)

    implementation(libs.hilt.android)
    ksp(libs.hilt.compiler)
    implementation(libs.androidx.hilt.navigation.compose)

    implementation(libs.androidx.room.runtime)
    implementation(libs.androidx.room.ktx)
    ksp(libs.androidx.room.compiler)

    implementation(libs.kotlinx.coroutines.android)

    // Pure-Java crypto (no NDK required; identical behavior on JVM tests and Android)
    implementation(libs.bouncycastle.prov)

    // Offline QR generation & CameraX scanning (zero Play Services dependency)
    implementation(libs.zxing.core)
    implementation(libs.androidx.camera.core)
    implementation(libs.androidx.camera.camera2)
    implementation(libs.androidx.camera.lifecycle)
    implementation(libs.androidx.camera.view)
    implementation(libs.firebase.messaging)

    testImplementation(libs.junit)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.robolectric)
    testImplementation(libs.androidx.test.core)
    testImplementation(libs.androidx.room.testing)
    testImplementation(libs.org.json)
}
