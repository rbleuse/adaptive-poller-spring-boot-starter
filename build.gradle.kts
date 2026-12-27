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
val actuatorRuntime by configurations.creating

dependencies {
    api(libs.kotlin.stdlib)
    compileOnly(platform(libs.spring.boot.bom))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.micrometer.core)
    compileOnly(libs.slf4j.api)
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.coroutines.core)
    implementation(libs.kotlinx.coroutines.slf4j)
    testImplementation(libs.kotlinx.coroutines.test)

    testImplementation(platform("org.springframework.boot:spring-boot-dependencies:$testBootVersion"))
    testImplementation("io.micrometer:context-propagation")
    actuatorRuntime(platform("org.springframework.boot:spring-boot-dependencies:$testBootVersion"))
    actuatorRuntime("org.springframework.boot:spring-boot-starter-actuator")
    actuatorRuntime("org.springframework.boot:spring-boot-starter-webmvc")
    testImplementation(libs.logback.classic)
    testImplementation(libs.micrometer.core)
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotest.assertions.core)
    testImplementation(libs.mockk)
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

val testActuator = tasks.register<Test>("testActuator") {
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath + actuatorRuntime
    useJUnitPlatform { includeTags("actuator") }
}

tasks.withType<Test>().configureEach {
    if (name != "testActuator") {
        useJUnitPlatform { excludeTags("actuator") }
        doFirst {
            check(classpath.none { it.name.startsWith("spring-boot-actuator") || it.name.startsWith("spring-boot-health") })
        }
    }
    doFirst {
        check(classpath.any { it.name == "spring-boot-$testBootVersion.jar" }) {
            "Expected Spring Boot $testBootVersion on the test classpath"
        }
    }
}

// Compile consumers against the packaged library, without Spring or the test dependencies.
val consumer by sourceSets.creating {
    compileClasspath = files(tasks.jar) + configurations.runtimeClasspath.get().filter { !it.name.startsWith("kotlinx-coroutines") }
    runtimeClasspath = output + compileClasspath
}

val verifyConsumer by tasks.registering(JavaExec::class) {
    group = "verification"
    dependsOn("generatePomFileForStarterPublication")
    classpath = consumer.runtimeClasspath
    mainClass = "consumer.JavaConsumer"
    javaLauncher = javaToolchains.launcherFor { languageVersion = JavaLanguageVersion.of(17) }
    val starterJar = tasks.jar.get().archiveFileName.get()
    val pom = layout.buildDirectory.file("publications/starter/pom-default.xml")
    inputs.file(pom)
    doFirst {
        val unwanted = Regex("kotlinx-coroutines|spring-boot|micrometer")
        val dependencies = pom.get().asFile.readText().substringAfter("<dependencies>")
        check(!Regex("spring-boot|micrometer").containsMatchIn(dependencies))
        check(dependencies.split("<dependency>").count { "kotlinx-coroutines" in it && "<scope>runtime</scope>" in it } == 2)
        check(classpath.none { unwanted.containsMatchIn(it.name) && it.name != starterJar })
    }
}

tasks.check { dependsOn(testJava17, testJava21, testActuator, verifyConsumer) }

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
