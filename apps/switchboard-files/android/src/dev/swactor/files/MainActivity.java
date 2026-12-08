package dev.swactor.files;

import android.Manifest;
import android.app.Activity;
import android.app.NotificationManager;
import android.content.ActivityNotFoundException;
import android.content.ClipData;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.graphics.Insets;
import android.graphics.Typeface;
import android.net.Uri;
import android.os.BadParcelableException;
import android.os.Build;
import android.os.Bundle;
import android.provider.Settings;
import android.text.TextUtils;
import android.text.format.Formatter;
import android.view.View;
import android.view.ViewGroup;
import android.view.WindowInsets;
import android.widget.AdapterView;
import android.widget.ArrayAdapter;
import android.widget.BaseAdapter;
import android.widget.Button;
import android.widget.LinearLayout;
import android.widget.Spinner;
import android.widget.ListView;
import android.widget.ProgressBar;
import android.widget.TextView;
import java.util.Collections;
import java.util.List;

public final class MainActivity extends Activity {
    private static final int PICK_FILE = 1;
    private static final int NOTIFICATIONS = 2;
    private static final String SHARED_FILE = "shared_file";
    private static final String PICKED_FILE = "picked_file";
    private static final String NOTIFICATIONS_ASKED = "notifications_asked";
    private final Runnable listener = this::render;
    private FilesState state;
    private Uri sharedFile;
    private Uri pickedFile;
    private boolean returnedFromPicker;
    private Spinner destinations;
    private TextView connection;
    private Button refresh;
    private Button pick;
    private LinearLayout shared;
    private Button sendShared;
    private Button dismissShared;
    private Button enableNotifications;
    private LinearLayout transferring;
    private TextView phase;
    private ProgressBar progress;
    private Button cancel;
    private TextView feedback;
    private Button openDownload;
    private TextView listNote;
    private Rows rows;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        state = FilesState.get(this);
        buildView();
        if (savedInstanceState == null) {
            readShare(getIntent());
        } else {
            sharedFile = getUri(savedInstanceState, SHARED_FILE);
            pickedFile = getUri(savedInstanceState, PICKED_FILE);
        }
        render();
    }

    @SuppressWarnings("deprecation") // Untyped Parcelable accessor is needed on API 29–32.
    private static Uri getUri(Bundle state, String key) {
        return Build.VERSION.SDK_INT >= 33 ? state.getParcelable(key, Uri.class) : state.getParcelable(key);
    }

    @Override
    protected void onSaveInstanceState(Bundle outState) {
        super.onSaveInstanceState(outState);
        outState.putParcelable(SHARED_FILE, sharedFile);
        outState.putParcelable(PICKED_FILE, pickedFile);
    }

    @Override
    protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        readShare(intent);
    }

    @Override
    protected void onStart() {
        super.onStart();
        state.observe(listener);
        render();
    }

    @Override
    protected void onPostResume() {
        super.onPostResume();
        showNotificationOption();
        if (returnedFromPicker || pickedFile != null) {
            returnedFromPicker = false;
            Uri source = pickedFile;
            pickedFile = null;
            if (source != null) {
                if (state.active == null) {
                    state.send(source);
                } else {
                    state.showMessage("Finish the current transfer, then select the file again.");
                }
            }
            return;
        }
        state.refresh();
    }

    @Override
    protected void onStop() {
        state.unobserve(listener);
        super.onStop();
    }

    private void buildView() {
        ListView list = new ListView(this);
        list.setId(android.R.id.list);
        if (Build.VERSION.SDK_INT >= 35) {
            list.setOnApplyWindowInsetsListener((view, insets) -> {
                Insets bars = insets.getInsets(WindowInsets.Type.systemBars()
                        | WindowInsets.Type.displayCutout());
                view.setPadding(bars.left, bars.top, bars.right, bars.bottom);
                return insets;
            });
        }

        LinearLayout header = column();
        header.setPadding(dp(16), dp(12), dp(16), dp(8));
        heading(header, "Swactor Files", 28);
        heading(header, "Computer", 18);
        destinations = new Spinner(this);
        destinations.setContentDescription("Destination computer");
        header.addView(destinations);
        destinations.setOnItemSelectedListener(new AdapterView.OnItemSelectedListener() {
            @Override
            public void onItemSelected(AdapterView<?> parent, View view, int position, long id) {
                state.selectConnection(position);
            }

            @Override public void onNothingSelected(AdapterView<?> parent) {}
        });
        connection = text(header, 16, "");
        connection.setAccessibilityLiveRegion(View.ACCESSIBILITY_LIVE_REGION_POLITE);

        LinearLayout actions = new LinearLayout(this);
        header.addView(actions);
        refresh = button("Refresh", () -> state.refresh());
        pick = button("Send a file", this::pickFile);
        actions.addView(refresh, new LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1));
        actions.addView(pick, new LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1));
        text(header, 14, "Uploads go to From phone on the computer.");

        shared = column();
        header.addView(shared);
        text(shared, 16, "Another app shared a file. Send it to the computer?");
        sendShared = button("Send shared file", () -> {
            if (state.send(sharedFile)) {
                sharedFile = null;
                render();
            }
        });
        shared.addView(sendShared);
        dismissShared = button("Dismiss shared file", () -> {
            sharedFile = null;
            render();
        });
        shared.addView(dismissShared);

        transferring = column();
        header.addView(transferring);
        phase = text(transferring, 16, "");
        progress = new ProgressBar(this, null, android.R.attr.progressBarStyleHorizontal);
        progress.setMax(100);
        progress.setContentDescription("Transfer progress");
        transferring.addView(progress, ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.WRAP_CONTENT);
        cancel = button("Cancel transfer", () -> state.cancel(state.active, false));
        transferring.addView(cancel);
        feedback = text(header, 16, "");
        feedback.setAccessibilityLiveRegion(View.ACCESSIBILITY_LIVE_REGION_POLITE);
        openDownload = button("Open download", this::openDownload);
        header.addView(openDownload);

        enableNotifications = button("Enable transfer notifications", this::enableNotifications);
        header.addView(enableNotifications);
        heading(header, "To phone", 22);
        text(header, 14, "Downloads are saved in Downloads/Swactor Files.");
        list.addHeaderView(header, null, false);

        listNote = new TextView(this);
        listNote.setTextSize(16);
        listNote.setPadding(dp(16), dp(8), dp(16), dp(16));
        list.addFooterView(listNote, null, false);
        rows = new Rows();
        list.setAdapter(rows);
        list.setOnItemClickListener((parent, view, position, id) -> {
            Object item = parent.getItemAtPosition(position);
            if (item instanceof FilesState.RemoteFile) state.download((FilesState.RemoteFile) item);
        });
        setContentView(list);
    }

    private void render() {
        String status;
        if (state.listing) {
            status = "Checking connection…";
        } else {
            switch (state.availability) {
                case ONLINE: status = "Online"; break;
                case OFFLINE: status = "Offline — tap Refresh to retry."; break;
                case UNAUTHORIZED: status = FilesState.NOT_AUTHORIZED; break;
                case ERROR: status = "Couldn’t load files — tap Refresh to retry."; break;
                default: status = "Waiting to connect…"; break;
            }
        }
        setText(connection, status);
        String[] names = state.connectionNames();
        if (destinations.getAdapter() == null || destinations.getAdapter().getCount() != names.length) {
            ArrayAdapter<String> choices = new ArrayAdapter<>(this,
                    android.R.layout.simple_spinner_item, names);
            choices.setDropDownViewResource(android.R.layout.simple_spinner_dropdown_item);
            destinations.setAdapter(choices);
        }
        if (destinations.getSelectedItemPosition() != state.selectedConnection()) {
            destinations.setSelection(state.selectedConnection());
        }
        FilesState.Transfer active = state.active;
        boolean busy = active != null;
        destinations.setEnabled(!busy && !state.listing && names.length > 1);
        refresh.setEnabled(!state.listing && !busy);
        pick.setEnabled(!busy);
        shared.setVisibility(sharedFile == null ? View.GONE : View.VISIBLE);
        sendShared.setEnabled(!busy);
        transferring.setVisibility(busy ? View.VISIBLE : View.GONE);
        if (busy) {
            boolean stopping = active.cancel.isCanceled();
            boolean determinate = active.total > 0 && !stopping;
            int percent = determinate ? active.percent() : 0;
            String description = determinate ? active.phase() + " " + percent + "%" : active.phase();
            if (active.displayName != null) description += "\n" + active.displayName;
            setText(phase, description);
            progress.setIndeterminate(!determinate);
            if (determinate) progress.setProgress(percent);
            cancel.setEnabled(!stopping);
        }
        setText(feedback, state.message);
        feedback.setVisibility(state.message.isEmpty() ? View.GONE : View.VISIBLE);
        openDownload.setVisibility(state.savedDownload == null ? View.GONE : View.VISIBLE);
        rows.update(state.files, busy);
        if (state.more) {
            setText(listNote, "More files are on the computer.");
        } else if (state.files.isEmpty()) {
            setText(listNote, state.availability == FilesState.Availability.ONLINE
                    ? "No files in To phone." : "Files from the computer appear here.");
        } else {
            setText(listNote, "");
        }
        listNote.setVisibility(listNote.length() == 0 ? View.GONE : View.VISIBLE);
    }

    @SuppressWarnings("deprecation") // Platform Activity result dispatch; no AndroidX dependency.
    private void pickFile() {
        Intent pick = new Intent(Intent.ACTION_OPEN_DOCUMENT).addCategory(Intent.CATEGORY_OPENABLE)
                .setType("*/*");
        try {
            startActivityForResult(pick, PICK_FILE);
        } catch (ActivityNotFoundException | SecurityException unavailable) {
            state.showMessage("Couldn’t open the system file picker.");
        }
    }

    @Override
    @SuppressWarnings("deprecation")
    protected void onActivityResult(int requestCode, int resultCode, Intent data) {
        super.onActivityResult(requestCode, resultCode, data);
        if (requestCode != PICK_FILE) return;
        returnedFromPicker = true;
        if (resultCode != RESULT_OK) return;
        try {
            Uri source = data == null ? null : data.getData();
            if (FilesState.validSource(source)) {
                pickedFile = source;
            } else {
                state.showMessage("The selected file couldn’t be opened.");
            }
        } catch (BadParcelableException | ClassCastException malformed) {
            state.showMessage("The selected file couldn’t be opened.");
        }
    }

    private void openDownload() {
        FileIo.Download file = state.savedDownload;
        if (file == null) return;
        Intent intent = new Intent(Intent.ACTION_VIEW).setDataAndType(file.uri, file.type)
                .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);
        try {
            startActivity(intent);
        } catch (ActivityNotFoundException | SecurityException unavailable) {
            state.showMessage("Open the saved file from Downloads/Swactor Files.");
        }
    }

    @SuppressWarnings("deprecation") // Untyped Parcelable accessor is needed on API 29–32.
    private void readShare(Intent intent) {
        if (intent == null || !Intent.ACTION_SEND.equals(intent.getAction())) return;
        Uri source = null;
        try {
            ClipData clip = intent.getClipData();
            if (clip == null || clip.getItemCount() == 1) {
                source = Build.VERSION.SDK_INT >= 33
                        ? intent.getParcelableExtra(Intent.EXTRA_STREAM, Uri.class)
                        : intent.getParcelableExtra(Intent.EXTRA_STREAM);
                if (source == null && clip != null) source = clip.getItemAt(0).getUri();
            }
        } catch (BadParcelableException | ClassCastException malformed) {
            // An exported share activity can receive arbitrary extras.
        }
        sharedFile = FilesState.validSource(source) ? source : null;
        state.showMessage(sharedFile == null ? "Share one file, or use Send a file to pick it." : "");
    }

    private void showNotificationOption() {
        NotificationManager manager = getSystemService(NotificationManager.class);
        enableNotifications.setVisibility(manager.areNotificationsEnabled() ? View.GONE : View.VISIBLE);
    }

    private void enableNotifications() {
        SharedPreferences settings = getPreferences(MODE_PRIVATE);
        if (Build.VERSION.SDK_INT >= 33
                && checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
                && (!settings.getBoolean(NOTIFICATIONS_ASKED, false)
                    || shouldShowRequestPermissionRationale(Manifest.permission.POST_NOTIFICATIONS))) {
            settings.edit().putBoolean(NOTIFICATIONS_ASKED, true).apply();
            requestPermissions(new String[]{Manifest.permission.POST_NOTIFICATIONS}, NOTIFICATIONS);
            return;
        }
        Intent intent = new Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS)
                .putExtra(Settings.EXTRA_APP_PACKAGE, getPackageName());
        try {
            startActivity(intent);
        } catch (ActivityNotFoundException unavailable) {
            state.showMessage("Enable notifications for Swactor Files in Android settings.");
        }
    }

    @Override
    public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
        if (requestCode == NOTIFICATIONS) showNotificationOption();
    }

    private LinearLayout column() {
        LinearLayout result = new LinearLayout(this);
        result.setOrientation(LinearLayout.VERTICAL);
        return result;
    }

    private Button button(String title, Runnable action) {
        Button result = new Button(this);
        result.setText(title);
        result.setAllCaps(false);
        result.setOnClickListener(view -> action.run());
        return result;
    }

    private TextView text(LinearLayout parent, int size, String content) {
        TextView result = new TextView(this);
        result.setTextSize(size);
        result.setText(content);
        parent.addView(result);
        return result;
    }

    private void heading(LinearLayout parent, String title, int size) {
        TextView result = text(parent, size, title);
        result.setTypeface(Typeface.DEFAULT, Typeface.BOLD);
        result.setAccessibilityHeading(true);
        result.setPadding(0, dp(8), 0, dp(2));
    }

    private static void setText(TextView view, String content) {
        if (!TextUtils.equals(view.getText(), content)) view.setText(content);
    }

    private int dp(int amount) {
        return Math.round(amount * getResources().getDisplayMetrics().density);
    }

    private final class Rows extends BaseAdapter {
        private List<FilesState.RemoteFile> files = Collections.emptyList();
        private boolean busy;

        void update(List<FilesState.RemoteFile> entries, boolean transferring) {
            if (files == entries && busy == transferring) return;
            files = entries;
            busy = transferring;
            notifyDataSetChanged();
        }

        @Override public int getCount() { return files.size(); }
        @Override public FilesState.RemoteFile getItem(int position) { return files.get(position); }
        @Override public long getItemId(int position) { return position; }
        @Override public boolean areAllItemsEnabled() { return false; }
        @Override public boolean isEnabled(int position) { return !busy; }

        @Override
        public View getView(int position, View convertView, ViewGroup parent) {
            FileRow row = convertView == null ? new FileRow() : (FileRow) convertView;
            FilesState.RemoteFile file = getItem(position);
            row.name.setText(file.name);
            String size = Formatter.formatFileSize(MainActivity.this, file.size);
            row.details.setText("Download · " + size);
            row.setContentDescription("Download " + file.name + ", " + size);
            row.setEnabled(!busy);
            return row;
        }
    }

    private final class FileRow extends LinearLayout {
        final TextView name;
        final TextView details;

        FileRow() {
            super(MainActivity.this);
            setOrientation(VERTICAL);
            setPadding(dp(16), dp(9), dp(16), dp(9));
            setMinimumHeight(dp(48));
            name = text(this, 17, "");
            details = text(this, 14, "");
            name.setImportantForAccessibility(View.IMPORTANT_FOR_ACCESSIBILITY_NO);
            details.setImportantForAccessibility(View.IMPORTANT_FOR_ACCESSIBILITY_NO);
        }
    }
}
