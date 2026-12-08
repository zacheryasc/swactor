package dev.swactor.files;

import android.content.Context;
import java.io.IOException;

final class NativeFiles {
    static {
        System.loadLibrary("switchboard_files");
    }

    private NativeFiles() {}

    static final class TransferFailure extends IOException {
        private static final long serialVersionUID = 1L;

        TransferFailure(String message) {
            super(message);
        }
    }

    interface Observer {
        boolean progress(long done, long total);
    }

    static native void initialize(Context context) throws IOException;

    static native String list(String config, String identityPath) throws IOException;

    static native void upload(String config, String identityPath, String name, long size,
            int fd, Observer observer) throws IOException;

    static native void download(String config, String identityPath, String name, int fd,
            Observer observer) throws IOException;
}
