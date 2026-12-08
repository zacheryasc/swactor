package dev.swactor.files;

import android.content.ContentResolver;
import android.content.Context;
import android.content.Intent;
import android.database.SQLException;
import android.net.Uri;
import android.os.CancellationSignal;
import android.os.Handler;
import android.os.Looper;
import android.os.OperationCanceledException;
import android.os.SystemClock;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

// Shared by the activity and its foreground service. State and listeners live on the main thread.
final class FilesState {
    private static final String CANCELED = "Transfer canceled.";
    static final String NOT_AUTHORIZED = "Not authorized.";

    enum Availability { UNKNOWN, ONLINE, OFFLINE, UNAUTHORIZED, ERROR }

    static final class RemoteFile {
        final String name;
        final long size;

        RemoteFile(String name, long size) {
            this.name = name;
            this.size = size;
        }
    }

    static final class Transfer {
        final int id;
        final Uri source;
        final String name;
        String displayName;
        final CancellationSignal cancel = new CancellationSignal();
        boolean started;
        boolean timedOut;
        long done;
        long total = -1;
        FileIo.Download savedDownload;

        Transfer(int id, Uri source, String name) {
            this.id = id;
            this.source = source;
            this.name = name;
        }

        boolean sending() {
            return source != null;
        }

        String phase() {
            if (cancel.isCanceled()) return "Stopping transfer…";
            if (sending()) return started ? "Sending file…" : "Preparing file…";
            return started ? "Downloading file…" : "Preparing download…";
        }

        int percent() {
            return total > 0 ? (int) Math.min(100, Math.max(0, done * 100.0 / total)) : 0;
        }
    }

    final class Progress implements NativeFiles.Observer {
        private final Transfer transfer;
        private long lastPosted = -250;
        private long lastDone;
        private long lastTotal;

        Progress(Transfer transfer) {
            this.transfer = transfer;
        }

        void started(String name, long size) {
            lastTotal = size;
            main.post(() -> {
                if (active != transfer || transfer.cancel.isCanceled()) return;
                transfer.started = true;
                transfer.displayName = name;
                transfer.total = size;
                changed();
            });
        }

        @Override
        public boolean progress(long done, long total) {
            if (transfer.cancel.isCanceled()) return false;
            long now = SystemClock.elapsedRealtime();
            if ((done != lastDone || total != lastTotal)
                    && (now - lastPosted >= 250 || (total > 0 && done == total))) {
                lastPosted = now;
                lastDone = done;
                lastTotal = total;
                main.post(() -> {
                    if (active != transfer || transfer.cancel.isCanceled()) return;
                    transfer.done = done;
                    transfer.total = total;
                    changed();
                });
            }
            return !transfer.cancel.isCanceled();
        }
    }

    private static FilesState instance;
    private final Context context;
    private final FileIo io;
    private final Handler main = new Handler(Looper.getMainLooper());
    // Native calls share one identity and may need to consume the first-use grant.
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final Set<Runnable> listeners = new LinkedHashSet<>();
    private int nextTransfer;
    private boolean refreshDeferred;
    private List<String> connections = Collections.emptyList();
    Availability availability = Availability.UNKNOWN;
    List<RemoteFile> files = Collections.emptyList();
    boolean more;
    boolean listing;
    Transfer active;
    FileIo.Download savedDownload;
    String message = "";

    static FilesState get(Context context) {
        if (instance == null) instance = new FilesState(context.getApplicationContext());
        return instance;
    }

    private FilesState(Context context) {
        this.context = context;
        io = new FileIo(context);
        loadConnections();
    }

    private void loadConnections() {
        try {
            io.connect();
            connections = Arrays.asList(io.names());
        } catch (IOException | LinkageError | SecurityException error) {
            connections = Collections.emptyList();
        }
    }

    String[] connectionNames() {
        return connections.toArray(new String[0]);
    }

    int selectedConnection() {
        return io.selected();
    }

    boolean selectConnection(int index) {
        if (active != null || listing) return false;
        if (index == io.selected()) return false;
        try {
            io.select(index);
        } catch (IOException | LinkageError | SecurityException error) {
            showMessage("Couldn’t load connection settings.");
            return false;
        }
        availability = Availability.UNKNOWN;
        files = Collections.emptyList();
        more = false;
        savedDownload = null;
        message = "";
        refresh();
        return true;
    }

    void observe(Runnable listener) {
        listeners.add(listener);
    }

    void unobserve(Runnable listener) {
        listeners.remove(listener);
    }

    private void changed() {
        for (Runnable listener : listeners) listener.run();
    }

    void showMessage(String text) {
        message = text;
        changed();
    }

    void refresh() {
        if (active != null) {
            refreshDeferred = true;
            return;
        }
        if (listing) return;
        if (connections.isEmpty()) loadConnections();
        if (connections.isEmpty()) {
            availability = Availability.ERROR;
            message = "Couldn’t load connection settings.";
            changed();
            return;
        }
        listing = true;
        changed();
        worker.execute(this::fetchList);
    }

    private void fetchList() {
        io.recover();
        try {
            io.connect();
        } catch (IOException | LinkageError | SecurityException error) {
            main.post(() -> listFinished(Availability.ERROR, null, false));
            return;
        }
        try {
            JSONObject result = new JSONObject(io.list());
            JSONArray entries = result.getJSONArray("files");
            List<RemoteFile> received = new ArrayList<>(entries.length());
            for (int i = 0; i < entries.length(); i++) {
                JSONObject entry = entries.getJSONObject(i);
                String name = entry.getString("name");
                long size = entry.getLong("size");
                if (name.isEmpty() || size < 0) throw new JSONException("Invalid file entry");
                received.add(new RemoteFile(name, size));
            }
            boolean hasMore = result.getBoolean("more");
            main.post(() -> listFinished(Availability.ONLINE, received, hasMore));
        } catch (AccessDeniedException denied) {
            main.post(() -> listFinished(Availability.UNAUTHORIZED, null, false));
        } catch (NativeFiles.TransferFailure rejected) {
            main.post(() -> listFinished(Availability.ERROR, null, false));
        } catch (IOException error) {
            main.post(() -> listFinished(Availability.OFFLINE, null, false));
        } catch (JSONException | LinkageError error) {
            main.post(() -> listFinished(Availability.ERROR, null, false));
        }
    }

    private void listFinished(Availability result, List<RemoteFile> received, boolean hasMore) {
        availability = result;
        if (received != null) {
            files = received;
            more = hasMore;
        } else if (result == Availability.UNAUTHORIZED) {
            files = Collections.emptyList();
            more = false;
        }
        listing = false;
        changed();
    }

    static boolean validSource(Uri source) {
        return source != null && source.isHierarchical()
                && ContentResolver.SCHEME_CONTENT.equals(source.getScheme())
                && source.getAuthority() != null && !source.getAuthority().isEmpty();
    }

    boolean send(Uri source) {
        if (!validSource(source)) {
            showMessage("Choose a file from the system file picker.");
            return false;
        }
        return start(source, null);
    }

    void download(RemoteFile file) {
        start(null, file.name);
    }

    private boolean start(Uri source, String name) {
        if (active != null) return false;
        savedDownload = null;
        Transfer transfer = new Transfer(++nextTransfer, source, name);
        active = transfer;
        Intent start = TransferService.startIntent(context, transfer);
        try {
            if (context.startForegroundService(start) == null) {
                startFailed(transfer, "Couldn’t start the transfer. Try again.");
                return false;
            }
        } catch (SecurityException | IllegalArgumentException denied) {
            startFailed(transfer, source != null ? "Couldn’t access this file. Choose it again."
                    : "Couldn’t start the download. Try again.");
            return false;
        } catch (IllegalStateException notVisible) {
            startFailed(transfer, "Open Swactor Files and try again.");
            return false;
        }
        showMessage("");
        return true;
    }

    void startFailed(Transfer transfer, String error) {
        if (active == transfer) finish(transfer, error);
    }

    void execute(Transfer transfer) {
        worker.execute(() -> {
            String result = perform(transfer);
            main.post(() -> finish(transfer,
                    transfer.timedOut && CANCELED.equals(result)
                            ? "Android stopped the transfer. Open the app and try again." : result));
        });
    }

    void cancel(Transfer transfer, boolean timedOut) {
        if (active != transfer || transfer == null) return;
        transfer.timedOut |= timedOut;
        if (transfer.cancel.isCanceled()) return;
        transfer.cancel.cancel();
        changed();
    }

    private String perform(Transfer transfer) {
        try {
            transfer.cancel.throwIfCanceled();
            io.recover();
            io.connect();
            Progress progress = new Progress(transfer);
            if (transfer.sending()) {
                io.upload(transfer, progress);
                return "File sent to From phone.";
            }
            transfer.savedDownload = io.download(transfer, progress);
            String name = transfer.savedDownload.name;
            return name == null ? "Saved in Downloads/Swactor Files."
                    : "Saved " + name + " in Downloads/Swactor Files.";
        } catch (OperationCanceledException canceled) {
            return CANCELED;
        } catch (AccessDeniedException denied) {
            return NOT_AUTHORIZED;
        } catch (NativeFiles.TransferFailure failure) {
            return failure.getMessage();
        } catch (FileNotFoundException | SecurityException | IllegalArgumentException
                 | UnsupportedOperationException | SQLException error) {
            return transfer.sending() ? "Couldn’t read this file. Choose it again."
                    : "Couldn’t save to Downloads.";
        } catch (IOException | LinkageError error) {
            if (transfer.cancel.isCanceled()) return CANCELED;
            return transfer.sending() ? "Couldn’t send the file. Check the connection and try again."
                    : "Couldn’t download the file. Check the connection and try again.";
        }
    }

    private void finish(Transfer transfer, String result) {
        if (active != transfer) return;
        active = null;
        savedDownload = transfer.savedDownload;
        showMessage(result);
        if (refreshDeferred) {
            refreshDeferred = false;
            refresh();
        }
    }
}
