import com.google.protobuf.gradle.id
import com.google.protobuf.gradle.proto

plugins {
    kotlin("jvm") version "2.4.21"
    id("com.google.protobuf") version "0.10.1"
    application
}

repositories { mavenCentral() }

val grpcVersion = "1.86.0"
val protobufVersion = "4.36.2"

dependencies {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.23.1")
    implementation("com.google.protobuf:protobuf-java:$protobufVersion")
    implementation("io.grpc:grpc-protobuf:$grpcVersion")
    implementation("io.grpc:grpc-stub:$grpcVersion")
    runtimeOnly("io.grpc:grpc-netty-shaded:$grpcVersion")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")

    testImplementation(kotlin("test"))
    testImplementation("io.kotest:kotest-property:6.3.0")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
}

// The only thing shared with the engine is the contract.
sourceSets { main { proto { srcDir("../contracts/proto") } } }

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:$protobufVersion" }
    plugins { id("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:$grpcVersion" } }
    generateProtoTasks { all().forEach { task -> task.plugins { id("grpc") } } }
}

application { mainClass.set("reef.intake.MainKt") }
kotlin { jvmToolchain(21) }
tasks.test { useJUnitPlatform() }
