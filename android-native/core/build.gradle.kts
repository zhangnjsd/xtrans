import java.util.Properties

plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "org.xtrans.core"
    compileSdk = 35
    defaultConfig { minSdk = 29 }
    buildTypes {
        debug {
            buildConfigField("String", "RUST_LIB_DIR", "\"${findRustLibDir("debug")}\"")
        }
        release {
            buildConfigField("String", "RUST_LIB_DIR", "\"${findRustLibDir("release")}\"")
        }
    }
}

androidComponents {
    onVariants(selector().all()) { variant ->
        variant.sources.java?.addGeneratedSourceDirectory(
            tasks.register("generate${variant.name.replaceFirstChar { it.uppercase() }}Bindings", Exec::class) {
                workingDir = rootDir
                commandLine("./build-bindings.sh", if (variant.name.contains("release", true)) "release" else "debug")
            }
        ) { task -> task.map { file("src/main/java") } }
    }
}

tasks.register("buildRust") {
    val rootDir = rootDir.parentFile
    val mode = if (gradle.startParameter.taskNames.any { it.contains("Release", true) }) "release" else "debug"
    val targets = listOf("aarch64-linux-android" to "arm64-v8a", "armv7-linux-androideabi" to "armeabi-v7a", "x86_64-linux-android" to "x86_64")
    outputs.dirs(targets.map { layout.projectDirectory.dir("src/main/jniLibs/${it.second}") })
    doLast {
        targets.forEach { (target, abi) ->
            exec {
                workingDir = rootDir
                commandLine("cargo", "ndk", "--target", target, "--platform", "29", "-o", file("src/main/jniLibs").absolutePath, "build", "-p", "xtrans-mobile")
                if (mode == "release") args("--release")
            }
        }
    }
}

dependencies {
    implementation("net.java.dev.jna:jna:5.17.0@aar")
}

fun findRustLibDir(mode: String): String {
    val file = rootDir.parentFile.resolve("local.properties")
    val configured = if (file.exists()) Properties().apply { file.inputStream().use(::load) }.getProperty("rust.libDir") else null
    return configured ?: "${rootDir.parentFile}/target/${if (mode == "release") "release" else "debug"}"
}
