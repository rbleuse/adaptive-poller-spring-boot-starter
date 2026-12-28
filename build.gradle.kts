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

val testBootVersion = providers.gradleProperty("testBootVersion").getOrElse(libs.versions.spring.boot.get())

// Tests select their own Boot BOM, and consumers manage their own Boot dependencies.
val springBootDependencyManagement = configurations.create("springBootDependencyManagement") {
    isCanBeConsumed = false
    isCanBeResolved = false
}
configurations.compileClasspath { extendsFrom(springBootDependencyManagement) }
configurations.runtimeClasspath { extendsFrom(springBootDependencyManagement) }

dependencies {
    add(springBootDependencyManagement.name, platform(libs.spring.boot.bom))
    api(libs.kotlin.stdlib)
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.micrometer.core)
    compileOnly(libs.slf4j.api)
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.coroutines.core)
    implementation(libs.kotlinx.coroutines.slf4j)
    testImplementation(libs.kotlinx.coroutines.test)

    testImplementation(platform("org.springframework.boot:spring-boot-dependencies:$testBootVersion"))
    testImplementation("io.micrometer:context-propagation")
    testImplementation(libs.logback.classic)
    testImplementation(libs.micrometer.core)
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotest.assertions.core)
    testRuntimeOnly(libs.junit.platform.launcher)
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

val testJava21 = tasks.register<Test>("testJava21") {
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    javaLauncher = javaToolchains.launcherFor {
        languageVersion = JavaLanguageVersion.of(21)
    }
    shouldRunAfter(testJava17)
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    doFirst {
        check(classpath.any { it.name == "spring-boot-$testBootVersion.jar" }) {
            "Expected Spring Boot $testBootVersion on the test classpath"
        }
    }
}

tasks.check { dependsOn(testJava17, testJava21) }

kover {
    currentProject {
        instrumentation {
            disabledForTestTasks.add(testJava17.name)
            disabledForTestTasks.add(testJava21.name)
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
            versionMapping {
                usage("java-runtime") { fromResolutionResult() }
            }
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
