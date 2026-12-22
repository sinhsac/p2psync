plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

val baseVersion = "0.4.1"
val gitShortSha: String = providers.environmentVariable("P2PSYNC_GIT_SHA").orNull
    ?.trim()
    ?.takeIf { it.isNotEmpty() }
    ?: providers.environmentVariable("GITHUB_SHA").orNull
        ?.trim()
        ?.takeIf { it.length >= 7 }
        ?.take(7)
    ?: runCatching {
        providers.exec {
            commandLine("git", "rev-parse", "--short=7", "HEAD")
        }.standardOutput.asText.get().trim()
    }.getOrDefault("")

val fullVersionName = if (gitShortSha.isNotEmpty()) "$baseVersion-$gitShortSha" else baseVersion
val ciRunNumber = providers.environmentVariable("GITHUB_RUN_NUMBER").orNull?.toIntOrNull()
val computedVersionCode = if (ciRunNumber != null) 100 + ciRunNumber else 5

android {
    namespace = "com.sinhsac.p2psync"
    compileSdk = 35

    defaultConfig {
        applicationId = "com.sinhsac.p2psync"
        minSdk = 26
        targetSdk = 35
        versionCode = computedVersionCode
        versionName = fullVersionName

        ndk {
            abiFilters += listOf("arm64-v8a", "armeabi-v7a", "x86_64")
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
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
        viewBinding = true
    }
}

dependencies {
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.appcompat:appcompat:1.7.0")
    implementation("com.google.android.material:material:1.12.0")
    implementation("androidx.constraintlayout:constraintlayout:2.1.4")
    implementation("androidx.lifecycle:lifecycle-runtime-ktx:2.8.4")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.8.1")
}
