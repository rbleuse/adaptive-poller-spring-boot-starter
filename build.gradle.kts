import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinVersion

plugins {
    kotlin("jvm") version "2.5.0"
    `java-library`
    `maven-publish`
    kotlin("plugin.spring") version "2.5.0"
    id("org.jetbrains.dokka") version "2.2.0"
    id("org.jmailen.kotlinter") version "6.0.0"
    id("org.jetbrains.kotlinx.kover") version "0.9.11"
}

group = "io.github.rbleuse"
version = "0.1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

val javaTarget = libs.versions.java.target.get()

java {
    toolchain.languageVersion = JavaLanguageVersion.of(25)
    sourceCompatibility = JavaVersion.toVersion(javaTarget)
    targetCompatibility = JavaVersion.toVersion(javaTarget)
    withSourcesJar()
}

kotlin {
    compilerOptions {
        apiVersion = KotlinVersion.KOTLIN_2_2
        languageVersion = KotlinVersion.KOTLIN_2_2
        jvmTarget = JvmTarget.fromTarget(javaTarget)
        freeCompilerArgs.add("-Xjdk-release=$javaTarget")
    }
}

dependencies {
    api(libs.kotlin.stdlib)
    compileOnly(platform(libs.spring.boot.bom))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.micrometer.core)
    compileOnly(libs.slf4j.api)
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.coroutines.core)
    implementation(libs.kotlinx.coroutines.slf4j)

    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.logback.classic)
    testImplementation(libs.micrometer.core)
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.kotest.assertions.core)
    testImplementation(libs.mockk)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}

val testJava17 = tasks.register<Test>("testJava17") {
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    javaLauncher = javaToolchains.launcherFor {
        languageVersion = JavaLanguageVersion.of(javaTarget)
    }
    shouldRunAfter(tasks.test)
}

tasks.check { dependsOn(testJava17) }

kover {
    currentProject {
        instrumentation {
            disabledForTestTasks.add(testJava17.name)
        }
    }
    reports {
        verify {
            rule {
                minBound(80)
            }
        }
    }
}

val dokkaJavadocJar = tasks.register<Jar>("dokkaJavadocJar") {
    archiveClassifier.set("javadoc")
    from(tasks.dokkaGeneratePublicationHtml.flatMap { it.outputDirectory })
}

publishing {
    publications {
        create<MavenPublication>("starter") {
            from(components["java"])
            artifact(dokkaJavadocJar)
        }
    }

    if (version.toString().endsWith("-SNAPSHOT")) {
        repositories {
            maven {
                name = "centralPortalSnapshots"
                url = uri("https://central.sonatype.com/repository/maven-snapshots/")
                credentials {
                    username = providers.environmentVariable("CENTRAL_PORTAL_USERNAME").orNull
                    password = providers.environmentVariable("CENTRAL_PORTAL_PASSWORD").orNull
                }
            }
        }
    }
}
