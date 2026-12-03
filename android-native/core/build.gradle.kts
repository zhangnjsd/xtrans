plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "org.xtrans.core"
    compileSdk = 35
    defaultConfig { minSdk = 29 }
    sourceSets["main"].jniLibs.srcDir("src/main/jniLibs")
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
}

// Rebuilds the native library and the UniFFI bindings for every Android ABI.
// The generated Kotlin is written to src/main/java, so run this after changing xtrans-mobile.
abstract class BuildRustTask : DefaultTask() {
    @get:Inject
    abstract val execOps: ExecOperations

    @get:Input
    abstract val mode: Property<String>

    @TaskAction
    fun run() {
        execOps.exec {
            workingDir = project.rootDir.parentFile
            commandLine("./build-bindings.sh", mode.get())
        }
    }
}

val mode = if (gradle.startParameter.taskNames.any { it.contains("Release", true) }) "release" else "debug"
tasks.register<BuildRustTask>("buildRust") {
    this.mode = mode
}

// The JVM encoding test loads the host build of the native library that
// build-bindings.sh copies into build/host-lib; AGP drops non-resource files
// from the test resource merge, so the path goes to JNA directly.
tasks.withType<Test>().configureEach {
    val hostLibrary = layout.projectDirectory.file("build/host-lib/libxtrans_mobile.so")
    doFirst {
        if (!hostLibrary.asFile.isFile) throw GradleException("run android-native/build-bindings.sh first")
    }
    systemProperty("uniffi.component.xtrans.libraryOverride", hostLibrary.asFile.absolutePath)
}

dependencies {
    testImplementation("junit:junit:4.13.2")
    testImplementation("net.java.dev.jna:jna:5.17.0")
    implementation("net.java.dev.jna:jna:5.17.0@aar")
    implementation("androidx.core:core-ktx:1.15.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.9.0")
    // Clipboard access as the shell user: the system exempts it from the foreground-only rule.
    api("dev.rikka.shizuku:api:13.1.5")
    implementation("dev.rikka.shizuku:provider:13.1.5")
    // ServiceManager and IClipboard are hidden from apps; the exemptions make them callable.
    implementation("org.lsposed.hiddenapibypass:hiddenapibypass:4.3")
}
