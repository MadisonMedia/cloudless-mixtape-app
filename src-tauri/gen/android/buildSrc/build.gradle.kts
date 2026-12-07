plugins {
    `kotlin-dsl`
}

gradlePlugin {
    plugins {
        create("pluginsForCoolKids") {
            id = "rust"
            implementationClass = "RustPlugin"
        }
    }
}

repositories {
    google()
    mavenCentral()
}

dependencies {
    compileOnly(gradleApi())
    implementation("com.android.tools.build:gradle:9.5.2")
}


// Keep build output out of the synced project folder (see MIXTAPE_GRADLE_BUILD_DIR in android.env).
System.getenv("MIXTAPE_GRADLE_BUILD_DIR")?.let { root ->
    layout.buildDirectory.set(file("$root/buildSrc"))
}
