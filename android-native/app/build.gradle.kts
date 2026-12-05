plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.compose")
}

val workspaceManifest = rootProject.file("../Cargo.toml").readText()
val workspacePackage = workspaceManifest
    .substringAfter("[workspace.package]", "")
    .substringBefore("\n[")
val releaseVersion = Regex("""(?m)^version\s*=\s*"([^"]+)"""")
    .find(workspacePackage)
    ?.groupValues
    ?.get(1)
    ?: error("workspace.package.version is missing from Cargo.toml")

android {
    namespace = "org.xtrans.app"
    compileSdk = 35

    defaultConfig {
        applicationId = "org.xtrans"
        minSdk = 29
        targetSdk = 35
        versionCode = 1
        versionName = releaseVersion
    }

    buildFeatures { compose = true }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
    // Release signing is configured from the environment so no secret lands in
    // the repository. Without XTRANS_KEYSTORE the release build stays unsigned.
    signingConfigs {
        create("release") {
            val keystore = System.getenv("XTRANS_KEYSTORE")
            if (keystore != null) {
                storeFile = file(keystore)
                storePassword = System.getenv("XTRANS_KEYSTORE_PASSWORD")
                keyAlias = System.getenv("XTRANS_KEY_ALIAS") ?: "xtrans"
                keyPassword = System.getenv("XTRANS_KEY_PASSWORD") ?: storePassword
            }
        }
    }
    buildTypes {
        release {
            isMinifyEnabled = true
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
            val keystore = System.getenv("XTRANS_KEYSTORE")
            if (keystore != null) {
                signingConfig = signingConfigs.getByName("release")
            }
        }
    }
    packaging { jniLibs.useLegacyPackaging = true }
}

dependencies {
    implementation(project(":core"))
    implementation(platform("androidx.compose:compose-bom:2025.02.00"))
    implementation("androidx.core:core-ktx:1.15.0")
    implementation("androidx.activity:activity-compose:1.10.0")
    implementation("androidx.lifecycle:lifecycle-runtime-compose:2.8.7")
    implementation("androidx.lifecycle:lifecycle-viewmodel-compose:2.8.7")
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.material3:material3")
}
