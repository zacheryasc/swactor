package dev.swactor.files;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.graphics.drawable.Icon;
import android.os.Build;
import android.os.IBinder;

public final class TransferService extends Service {
    private static final String CHANNEL = "transfers";
    private static final int NOTIFICATION_ID = 1;
    private static final String START = "dev.swactor.files.START_TRANSFER";
    private static final String CANCEL = "dev.swactor.files.CANCEL_TRANSFER";
    private static final String ID = "transfer_id";
    private final Runnable listener = this::updateNotification;
    private NotificationManager notifications;
    private FilesState state;
    private FilesState.Transfer transfer;
    private Notification.Builder builder;
    private String lastPhase;
    private int lastProgress;

    static Intent startIntent(Context context, FilesState.Transfer transfer) {
        Intent intent = new Intent(context, TransferService.class).setAction(START)
                .putExtra(ID, transfer.id);
        if (transfer.sending()) {
            // The service keeps the read grant if the activity's stack is closed during the send.
            intent.setData(transfer.source).addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);
        }
        return intent;
    }

    @Override
    public void onCreate() {
        super.onCreate();
        state = FilesState.get(this);
        notifications = getSystemService(NotificationManager.class);
        notifications.createNotificationChannel(new NotificationChannel(CHANNEL,
                "File transfers", NotificationManager.IMPORTANCE_LOW));
        state.observe(listener);
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent == null ? null : intent.getAction();
        int id = intent == null ? 0 : intent.getIntExtra(ID, 0);
        if (CANCEL.equals(action) && transfer != null && transfer.id == id) {
            state.cancel(transfer, false);
            return START_NOT_STICKY;
        }

        FilesState.Transfer requested = state.active;
        if (!START.equals(action) || requested == null || requested.id != id) {
            if (transfer == null) stopSelf(startId);
            return START_NOT_STICKY;
        }
        if (transfer != null) return START_NOT_STICKY;

        builder = notificationBuilder(requested);
        try {
            startForeground(NOTIFICATION_ID, notification(requested),
                    ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC);
        } catch (SecurityException | IllegalStateException error) {
            builder = null;
            state.startFailed(requested, "Couldn’t run the transfer. Open Swactor Files and try again.");
            stopSelf(startId);
            return START_NOT_STICKY;
        }
        transfer = requested;
        state.execute(requested);
        return START_NOT_STICKY;
    }

    private Notification.Builder notificationBuilder(FilesState.Transfer requested) {
        Intent open = new Intent(this, MainActivity.class).setAction(Intent.ACTION_MAIN)
                .addCategory(Intent.CATEGORY_LAUNCHER)
                .addFlags(Intent.FLAG_ACTIVITY_CLEAR_TOP | Intent.FLAG_ACTIVITY_SINGLE_TOP);
        PendingIntent content = PendingIntent.getActivity(this, 0, open, PendingIntent.FLAG_IMMUTABLE);
        Intent cancel = new Intent(this, TransferService.class).setAction(CANCEL).putExtra(ID, requested.id);
        PendingIntent cancelAction = PendingIntent.getService(this, requested.id, cancel,
                PendingIntent.FLAG_IMMUTABLE);
        Icon close = Icon.createWithResource(this, android.R.drawable.ic_menu_close_clear_cancel);
        Notification.Builder result = new Notification.Builder(this, CHANNEL)
                .setSmallIcon(requested.sending() ? android.R.drawable.stat_sys_upload
                        : android.R.drawable.stat_sys_download)
                .setContentTitle("Swactor Files")
                .setContentIntent(content)
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .addAction(new Notification.Action.Builder(close, "Cancel transfer", cancelAction).build());
        if (Build.VERSION.SDK_INT >= 31) {
            result.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE);
        }
        return result;
    }

    private static int progress(FilesState.Transfer current) {
        return current.total > 0 && !current.cancel.isCanceled() ? current.percent() : -1;
    }

    private Notification notification(FilesState.Transfer current) {
        lastPhase = current.phase();
        lastProgress = progress(current);
        return builder.setContentText(lastPhase).setProgress(100, Math.max(0, lastProgress),
                lastProgress < 0).build();
    }

    private void updateNotification() {
        if (transfer == null) return;
        if (state.active != transfer) {
            finishForeground();
            stopSelf();
        } else if (!lastPhase.equals(transfer.phase()) || lastProgress != progress(transfer)) {
            notifications.notify(NOTIFICATION_ID, notification(transfer));
        }
    }

    private void finishForeground() {
        transfer = null;
        builder = null;
        stopForeground(STOP_FOREGROUND_REMOVE);
    }

    @Override
    public void onTimeout(int startId, int foregroundServiceType) {
        FilesState.Transfer timedOut = transfer;
        finishForeground();
        stopSelf();
        state.cancel(timedOut, true);
    }

    @Override
    public void onDestroy() {
        state.unobserve(listener);
        state.cancel(transfer, false);
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
