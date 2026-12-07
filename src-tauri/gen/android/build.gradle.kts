buildscript {
    repositories {
        google()
        mavenCentral()
    }
    dependencies {
        classpath("com.android.tools.build:gradle:9.5.2")
        classpath("org.jetbrains.kotlin:kotlin-gradle-plugin:2.2.10")
    }
}

allprojects {
    repositories {
        google()
        mavenCentral()
    }
    // Keep build output out of the synced project folder (see MIXTAPE_GRADLE_BUILD_DIR in android.env).
    System.getenv("MIXTAPE_GRADLE_BUILD_DIR")?.let { root ->
        layout.buildDirectory.set(file("$root/${project.name}"))
    }
}

tasks.register("clean").configure {
    delete("build")
}

