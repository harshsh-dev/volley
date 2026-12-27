// Client and worker for Lightkeel. `./gradlew test` builds and tests it (the tests need a server at
// ORCH_URL); `./gradlew publishToMavenCentral` publishes it, see docs/RELEASING.md.
plugins {
    `java-library`
    id("com.vanniktech.maven.publish") version "0.34.0"
}

repositories {
    mavenCentral()
}

dependencies {
    // Part of the API: Client takes an ObjectMapper, Task returns JsonNode.
    api("com.fasterxml.jackson.core:jackson-databind:2.23.1")
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// The versions in gradle.lockfile, which the vulnerability audit reads. After changing a
// dependency: ./gradlew dependencies --write-locks
dependencyLocking {
    lockAllConfigurations()
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 17
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all,-serial", "-Werror"))
}

tasks.test {
    useJUnitPlatform()
}

// The test classpath, for running the example and the conformance worker with plain `java`.
val writeClasspath by tasks.registering {
    val classpath = sourceSets.test.get().runtimeClasspath
    val out = layout.buildDirectory.file("classpath.txt")
    inputs.files(classpath)
    outputs.file(out)
    doLast { out.get().asFile.writeText(classpath.asPath) }
}

mavenPublishing {
    publishToMavenCentral(automaticRelease = true)
    // Maven Central requires signatures; the release workflow passes the key. Without one,
    // publishToMavenLocal still works for trying a build.
    if (providers.gradleProperty("signingInMemoryKey").isPresent) {
        signAllPublications()
    }
    coordinates(project.group.toString(), "lightkeel-sdk", project.version.toString())
    pom {
        name = "Lightkeel SDK"
        description = "Client and worker for Lightkeel, a task orchestrator"
        url = "https://github.com/lightkeel/lightkeel"
        inceptionYear = "2026"
        licenses {
            license {
                name = "MIT"
                url = "https://opensource.org/license/mit"
            }
            license {
                name = "Apache-2.0"
                url = "https://www.apache.org/licenses/LICENSE-2.0"
            }
        }
        developers {
            developer {
                id = "harshsh-dev"
                name = "harshsh-dev"
                url = "https://github.com/harshsh-dev"
            }
        }
        scm {
            url = "https://github.com/lightkeel/lightkeel"
            connection = "scm:git:https://github.com/lightkeel/lightkeel.git"
            developerConnection = "scm:git:ssh://git@github.com/lightkeel/lightkeel.git"
        }
    }
}
