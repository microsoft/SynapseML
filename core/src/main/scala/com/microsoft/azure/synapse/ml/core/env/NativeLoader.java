// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.core.env;

import java.io.*;
import java.nio.file.Files;
import java.util.Locale;

/**
 * A helper class for loading native libraries from Java
 *
 * <p>Some Java interfaces depend on native libraries that need to be loaded at runtime.
 * This class is a simple utility that can load the native libraries from a jar in one of two ways:</p>
 *
 * <ul>
 * <li>By name: If a particular native library is needed, it will extract it to a temp folder
 *     (along with its dependencies) and load it from there.</li>
 * <li>All libraries: all libraries will be extracted to a temp folder and the libraries in the
 *     load manifest are loaded in the order provided, or loaded in the order specified in the
 *     native manifest if no load manifest is provided. </li>
 * </ul>
 *
 * <p>The jar with the native libraries must contain a file name 'NATIVE_MANIFEST' that lists
 * all native files (one per line, full name) to be extracted. If the loadAll() method is used,
 * the libraries will be loaded in the order specified in the manifest. The native libraries should be
 * in folders describing the OS they run on: linux, windows, mac. </p>
 * */
public class NativeLoader implements Serializable {

    // Tests simulate another os.arch on the calling thread instead of changing JVM-wide properties.
    private static final ThreadLocal<String> architectureOverride = new ThreadLocal<>();
    private static final String DEFAULT_ARM64_DIRECTORY = "aarch64";

    private final String resourcesPath;
    private final String componentName;
    private Boolean extractionDone = false;
    private File tempDir = null;

    private File getOrCreateTempDir() throws IOException {
        if (tempDir == null) {
            tempDir = Files.createTempDirectory("mml-natives").toFile();
            tempDir.deleteOnExit();
        }

        return tempDir;
    }

    public NativeLoader(String topLevelResourcesPath) {
        this(topLevelResourcesPath, topLevelResourcesPath);
    }

    public NativeLoader(String topLevelResourcesPath, String componentName) {
        this(topLevelResourcesPath, componentName, DEFAULT_ARM64_DIRECTORY);
    }

    /**
     * @param arm64Directory the per-OS directory holding ARM64 natives, for jars that do not use "aarch64"
     *                       (for example, openpnp OpenCV uses "ARMv8")
     */
    public NativeLoader(String topLevelResourcesPath, String componentName, String arm64Directory) {
        this.resourcesPath = getResourcesPath(
                topLevelResourcesPath, System.getProperty("os.name"), isArm64(), arm64Directory);
        this.componentName = componentName;
    }

    /**
     * Loads a named native library from the jar file
     *
     * <p>This method will first try to load the library from java.library.path system property.
     * Only if that fails, the named native library and its dependencies will be extracted to
     * a temporary folder and loaded from there.</p>
     * */
    public void loadLibraryByName(String libName) {
        try {
            // First try loading by name
            // It's possible that the native library is already on a path java can discover
            System.loadLibrary(libName);
        }
        catch (UnsatisfiedLinkError e) {
            try {
                // Get the OS specific library name
                libName = System.mapLibraryName(libName);
                extractNativeLibraries(libName);
                // Try to load library from extracted native resources
                System.load(getOrCreateTempDir().getAbsolutePath() + File.separator + libName);
            }
            catch (Exception ee) {
                if (isArm64()) {
                    throw unsupportedOnArm(libName, ee, e);
                }
                throw new UnsatisfiedLinkError(String.format(
                        "Could not load the native libraries because " +
                        "we encountered the following problems: %s and %s",
                        e.getMessage(), ee.getMessage()));
            }
            catch (UnsatisfiedLinkError ee) {
                if (isArm64()) {
                    throw unsupportedOnArm(libName, ee, e);
                }
                throw ee;
            }
        }
    }

    private UnsupportedOperationException unsupportedOnArm(String libName, Throwable cause,
                                                           UnsatisfiedLinkError systemLibraryError) {
        String message;
        if (cause instanceof FileNotFoundException) {
            message = String.format(
                    "%s is not supported on ARM with the available native library %s. " +
                    "Install a compatible ARM64 native library or use x64 compute. Resource path: %s",
                    componentName, libName, resourcesPath);
        } else {
            // The bundled ARM64 library exists, so a load failure usually means a missing system library.
            message = String.format(
                    "%s could not load its ARM64 native library %s from %s: %s. " +
                    "Install the system libraries it requires or use x64 compute.",
                    componentName, libName, resourcesPath, cause.getMessage());
        }
        UnsupportedOperationException error = new UnsupportedOperationException(message, cause);
        // Keep the java.library.path failure, which explains why an installed library was not used.
        error.addSuppressed(systemLibraryError);
        return error;
    }

    public static boolean isArm64() {
        String arch = architectureOverride.get();
        if (arch == null) {
            arch = System.getProperty("os.arch", "");
        }
        arch = arch.toLowerCase(Locale.ROOT);
        return arch.equals("aarch64") || arch.equals("arm64");
    }

    /** Sets or, when null, clears the calling thread's simulated os.arch and returns the previous value. */
    static String setArchitectureOverride(String architecture) {
        String previous = architectureOverride.get();
        if (architecture == null) {
            architectureOverride.remove();
        } else {
            architectureOverride.set(architecture);
        }
        return previous;
    }

    public static String getOSPrefix() {
        String OS = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        if (OS.contains("linux") || OS.contains("mac") || OS.contains("darwin")) {
            return "";
        } else if (OS.contains("windows")) {
            return "lib";
        } else {
            throw new UnsatisfiedLinkError(
                    String.format("This component doesn't currently have native support for OS: %s", OS)
            );
        }
    }

    private void extractNativeLibraries(String libName) throws IOException {
        if (!extractionDone) {
            extractResourceFromPath(libName, resourcesPath);
        }
        extractionDone = true;
    }

    static String getResourcesPath(String topLevelResourcesPath) {
        return getResourcesPath(topLevelResourcesPath, System.getProperty("os.name"), isArm64());
    }

    static String getResourcesPath(String topLevelResourcesPath, String osName, boolean arm64) {
        return getResourcesPath(topLevelResourcesPath, osName, arm64, DEFAULT_ARM64_DIRECTORY);
    }

    static String getResourcesPath(String topLevelResourcesPath, String osName, boolean arm64,
                                   String arm64Directory) {
        String sep = "/";
        String OS = osName.toLowerCase(Locale.ROOT);
        String architecture = arm64 ? arm64Directory : "x86_64";
        String resourcePrefix = topLevelResourcesPath + sep + "%s" + sep;
        if (OS.contains("linux")) {
            return String.format(resourcePrefix, "linux/" + architecture);
        } else if (OS.contains("windows")) {
            return String.format(resourcePrefix, "windows/" + architecture);
        } else if (OS.contains("mac") || OS.contains("darwin")) {
            return String.format(resourcePrefix, "osx/" + architecture);
        } else {
            throw new UnsatisfiedLinkError(
                String.format("This component doesn't currently have native support for OS: %s", OS)
            );
        }
    }

    private void extractResourceFromPath(String libName, String prefix) throws IOException {

        File temp = new File(getOrCreateTempDir().getPath() + File.separator + libName);
        temp.createNewFile();
        temp.deleteOnExit();

        if (!temp.exists()) {
            throw new FileNotFoundException(String.format(
                    "Temporary file %s could not be created. Make sure you can write to this location.",
                    temp.getAbsolutePath())
            );
        }

        String path = prefix + libName;
        InputStream inStream = NativeLoader.class.getResourceAsStream(path);
        if (inStream == null) {
            throw new FileNotFoundException(String.format("Could not find resource %s in jar.", path));
        }

        FileOutputStream outStream = new FileOutputStream(temp);
        byte[] buffer = new byte[1 << 18];
        int bytesRead;

        try {
            while ((bytesRead = inStream.read(buffer)) >= 0) {
                outStream.write(buffer, 0, bytesRead);
            }
        } finally {
            outStream.close();
            inStream.close();
        }
    }

}
