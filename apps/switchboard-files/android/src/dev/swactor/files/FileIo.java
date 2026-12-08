package dev.swactor.files;

import android.content.ContentResolver;
import android.content.ContentUris;
import android.content.ContentValues;
import android.content.Context;
import android.database.Cursor;
import android.database.SQLException;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.CancellationSignal;
import android.os.Environment;
import android.os.ParcelFileDescriptor;
import android.provider.MediaStore;
import android.provider.OpenableColumns;
import android.system.ErrnoException;
import android.system.Os;
import android.system.OsConstants;
import android.system.StructPollfd;
import android.webkit.MimeTypeMap;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

// Only used on the serial I/O worker. Every descriptor remains owned by Java.
final class FileIo {
    private static final String DOWNLOAD_PATH = Environment.DIRECTORY_DOWNLOADS + "/Swactor Files/";
    private static final Uri DOWNLOADS = MediaStore.Downloads.getContentUri(
            MediaStore.VOLUME_EXTERNAL_PRIMARY);
    private static final String PENDING = MediaStore.MediaColumns.IS_PENDING + "=1";
    private static final String OWN_PENDING = PENDING + " AND "
            + MediaStore.MediaColumns.RELATIVE_PATH + "=? AND "
            + MediaStore.MediaColumns.OWNER_PACKAGE_NAME + "=?";
    private final Context context;
    private final ContentResolver resolver;
    private final String identityPath;
    private final File staged;
    private List<Connection> connections = Collections.emptyList();
    private int selected;
    private String config;
    private boolean loaded;
    private boolean stagedRecovered;
    private boolean downloadsRecovered;

    FileIo(Context context) {
        this.context = context;
        resolver = context.getContentResolver();
        identityPath = new File(context.getFilesDir(), "phone.key").getAbsolutePath();
        staged = new File(context.getCacheDir(), "files-upload.part");
    }

    synchronized void connect() throws IOException {
        if (loaded) return;
        NativeFiles.initialize(context);
        String json;
        try {
            json = asset("connections.json");
        } catch (FileNotFoundException missing) {
            json = asset("connection.json");
        }
        try {
            JSONObject root = new JSONObject(json);
            JSONArray list = root.optJSONArray("connections");
            List<Connection> parsed = new ArrayList<>();
            if (list == null) {
                parsed.add(connection(root, root.optString("name", "Computer")));
            } else {
                for (int index = 0; index < list.length(); index++) {
                    JSONObject item = list.getJSONObject(index);
                    String name = item.optString("name", "");
                    if (name.isEmpty()) throw new JSONException("Connection name is missing");
                    parsed.add(connection(item, name));
                }
            }
            if (parsed.isEmpty()) throw new JSONException("No connection settings");
            connections = parsed;
            String saved = context.getSharedPreferences("connections", Context.MODE_PRIVATE)
                    .getString("selected", "");
            selected = 0;
            for (int index = 0; index < parsed.size(); index++) {
                if (parsed.get(index).name.equals(saved)) selected = index;
            }
            config = parsed.get(selected).config;
            loaded = true;
        } catch (JSONException error) {
            throw new IOException("Invalid baked connection settings", error);
        }
    }

    private String asset(String name) throws IOException {
        try (InputStream stream = context.getAssets().open(name)) {
            ByteArrayOutputStream data = new ByteArrayOutputStream();
            byte[] buffer = new byte[1024];
            int count;
            while ((count = stream.read(buffer)) != -1) data.write(buffer, 0, count);
            return new String(data.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static Connection connection(JSONObject source, String name) throws JSONException {
        JSONObject config = new JSONObject();
        config.put("host", source.getString("host"));
        config.put("relay", source.getString("relay"));
        config.put("grant", source.getString("grant"));
        return new Connection(name, config.toString());
    }

    static final class Connection {
        final String name;
        final String config;

        Connection(String name, String config) {
            this.name = name;
            this.config = config;
        }
    }

    String[] names() {
        String[] result = new String[connections.size()];
        for (int index = 0; index < result.length; index++) result[index] = connections.get(index).name;
        return result;
    }

    int selected() {
        return selected;
    }

    synchronized void select(int index) throws IOException {
        connect();
        if (index < 0 || index >= connections.size()) return;
        selected = index;
        config = connections.get(index).config;
        context.getSharedPreferences("connections", Context.MODE_PRIVATE).edit()
                .putString("selected", connections.get(index).name).apply();
    }

    String list() throws IOException {
        connect();
        return NativeFiles.list(config, identityPath);
    }

    void recover() {
        if (!stagedRecovered) {
            staged.delete();
            stagedRecovered = true;
        }
        try {
            recoverDownloads();
        } catch (IOException | SecurityException | IllegalArgumentException | SQLException ignored) {
            // If storage is unavailable, keep recovery pending and retry before the next download.
        }
    }

    @SuppressWarnings("deprecation") // API 29's way of including pending rows.
    private Cursor queryPendingDownloads() {
        String[] columns = {MediaStore.MediaColumns._ID};
        String[] args = {DOWNLOAD_PATH, context.getPackageName()};
        if (Build.VERSION.SDK_INT == 29) {
            return resolver.query(MediaStore.setIncludePending(DOWNLOADS), columns,
                    OWN_PENDING, args, null);
        }
        Bundle options = new Bundle();
        options.putString(ContentResolver.QUERY_ARG_SQL_SELECTION, OWN_PENDING);
        options.putStringArray(ContentResolver.QUERY_ARG_SQL_SELECTION_ARGS, args);
        options.putInt(MediaStore.QUERY_ARG_MATCH_PENDING, MediaStore.MATCH_INCLUDE);
        return resolver.query(DOWNLOADS, columns, options, null);
    }

    private void recoverDownloads() throws IOException {
        if (downloadsRecovered) return;
        try (Cursor rows = queryPendingDownloads()) {
            if (rows == null) throw new IOException("Downloads are unavailable");
            while (rows.moveToNext()) {
                resolver.delete(ContentUris.withAppendedId(DOWNLOADS, rows.getLong(0)), PENDING, null);
            }
        }
        downloadsRecovered = true;
    }

    void upload(FilesState.Transfer transfer, FilesState.Progress progress) throws IOException {
        // The picker and the share target both supply a grant for this content URI.
        Uri uri = transfer.source;
        CancellationSignal cancel = transfer.cancel;
        try (ParcelFileDescriptor source = resolver.openFileDescriptor(uri, "r", cancel)) {
            if (source == null) throw new FileNotFoundException();
            String name = displayName(uri, cancel);
            boolean seekable = rewind(source);
            long size = seekable ? source.getStatSize() : -1;
            if (size >= 0) {
                send(name, size, source, progress, cancel);
                return;
            }
            try {
                size = stage(source, seekable, cancel);
                try (ParcelFileDescriptor copy = ParcelFileDescriptor.open(staged,
                        ParcelFileDescriptor.MODE_READ_ONLY)) {
                    send(name, size, copy, progress, cancel);
                }
            } finally {
                staged.delete();
            }
        }
    }

    private String displayName(Uri uri, CancellationSignal cancel) {
        try (Cursor row = resolver.query(uri, new String[]{OpenableColumns.DISPLAY_NAME},
                null, null, null, cancel)) {
            if (row != null && row.moveToFirst()) {
                int column = row.getColumnIndex(OpenableColumns.DISPLAY_NAME);
                String name = column < 0 ? null : row.getString(column);
                if (name != null && !name.isEmpty()) return name;
            }
        } catch (UnsupportedOperationException ignored) {
            // Some share providers serve a descriptor without openable-column metadata.
        }
        return "Shared file";
    }

    private static boolean rewind(ParcelFileDescriptor source) throws IOException {
        try {
            Os.lseek(source.getFileDescriptor(), 0, OsConstants.SEEK_SET);
            return true;
        } catch (ErrnoException error) {
            if (error.errno == OsConstants.ESPIPE) return false;
            throw new IOException(error);
        }
    }

    private long stage(ParcelFileDescriptor source, boolean seekable, CancellationSignal cancel)
            throws IOException {
        StructPollfd[] poll = null;
        if (!seekable) {
            StructPollfd ready = new StructPollfd();
            ready.fd = source.getFileDescriptor();
            ready.events = (short) OsConstants.POLLIN;
            poll = new StructPollfd[]{ready};
        }
        long size = 0;
        byte[] buffer = new byte[128 * 1024];
        try (FileOutputStream output = new FileOutputStream(staged)) {
            for (;;) {
                cancel.throwIfCanceled();
                if (poll != null && Os.poll(poll, 250) == 0) continue;
                cancel.throwIfCanceled();
                int count = Os.read(source.getFileDescriptor(), buffer, 0, buffer.length);
                if (count == 0) {
                    source.checkError();
                    return size;
                }
                output.write(buffer, 0, count);
                size += count;
            }
        } catch (ErrnoException error) {
            throw new IOException(error);
        }
    }

    private void send(String name, long size, ParcelFileDescriptor source,
            FilesState.Progress progress, CancellationSignal cancel) throws IOException {
        cancel.throwIfCanceled();
        progress.started(name, size);
        NativeFiles.upload(config, identityPath, name, size, source.getFd(), progress);
    }

    static final class Download {
        final Uri uri;
        final String name;
        final String type;

        Download(Uri uri, String name, String type) {
            this.uri = uri;
            this.name = name;
            this.type = type;
        }
    }

    Download download(FilesState.Transfer transfer, FilesState.Progress progress) throws IOException {
        recoverDownloads();
        transfer.cancel.throwIfCanceled();
        String type = mimeType(transfer.name);
        ContentValues values = new ContentValues(4);
        values.put(MediaStore.MediaColumns.DISPLAY_NAME, transfer.name);
        values.put(MediaStore.MediaColumns.MIME_TYPE, type);
        values.put(MediaStore.MediaColumns.RELATIVE_PATH, DOWNLOAD_PATH);
        values.put(MediaStore.MediaColumns.IS_PENDING, 1);
        Uri pending = resolver.insert(DOWNLOADS, values);
        if (pending == null) throw new IOException("Downloads are unavailable");
        boolean published = false;
        try {
            try (ParcelFileDescriptor dest = resolver.openFileDescriptor(pending, "w", transfer.cancel)) {
                if (dest == null) throw new FileNotFoundException();
                transfer.cancel.throwIfCanceled();
                progress.started(transfer.name, -1);
                NativeFiles.download(config, identityPath, transfer.name, dest.getFd(), progress);
            }
            transfer.cancel.throwIfCanceled();
            values.clear();
            values.put(MediaStore.MediaColumns.IS_PENDING, 0);
            if (resolver.update(pending, values, PENDING, null) != 1) {
                throw new IOException("Could not publish download");
            }
            published = true;
        } finally {
            if (!published) discard(pending);
        }
        return new Download(pending, publishedName(pending), type);
    }

    private String publishedName(Uri uri) {
        try (Cursor row = resolver.query(uri, new String[]{MediaStore.MediaColumns.DISPLAY_NAME},
                null, null, null)) {
            return row != null && row.moveToFirst() ? row.getString(0) : null;
        } catch (IllegalArgumentException | SecurityException | SQLException unavailable) {
            // The file was published even if the provider cannot report its final display name.
            return null;
        }
    }

    private void discard(Uri pending) {
        try {
            resolver.delete(pending, PENDING, null);
        } catch (IllegalArgumentException | SecurityException | SQLException ignored) {
            downloadsRecovered = false;
        }
    }

    private static String mimeType(String name) {
        int dot = name.lastIndexOf('.');
        if (dot >= 0 && dot + 1 < name.length()) {
            String type = MimeTypeMap.getSingleton().getMimeTypeFromExtension(
                    name.substring(dot + 1).toLowerCase(Locale.ROOT));
            if (type != null) return type;
        }
        return "application/octet-stream";
    }
}
