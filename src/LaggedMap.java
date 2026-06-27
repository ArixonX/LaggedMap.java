import java.util.LinkedList;
import java.util.Set;
import java.util.concurrent.*;

public class LaggedMap<K, V> {

    //  שדות המחלקה
    private final int draftSeconds;
    private final ConcurrentHashMap<K, V> publishedMap;
    private final ConcurrentHashMap<K, LinkedList<V>> historyMap;
    private final Set<ScheduledFuture<?>> pendingDrafts;
    private final ScheduledExecutorService scheduler;
    private ConcurrentHashMap<K, V> backupMap;

    // סעיף א': בנאי
    public LaggedMap(int draftSeconds) {
        this.draftSeconds = draftSeconds;
        this.publishedMap = new ConcurrentHashMap<>();
        this.historyMap = new ConcurrentHashMap<>();
        this.pendingDrafts = ConcurrentHashMap.newKeySet();
        this.scheduler = Executors.newScheduledThreadPool(4);
        this.backupMap = new ConcurrentHashMap<>();

        startHistoryCleanupTask(); // הפעלת ה-Thread של סעיף ה'
        startBackupTask();         // הפעלת ה-Thread של סעיף ז'
    }

    //  סעיף ב': הכנסת נתונים (put)
    public void put(K key, V value) {
        Runnable publishTask = () -> {
            synchronized (this) {
                V oldValue = publishedMap.get(key);
                if (oldValue != null) {
                    historyMap.putIfAbsent(key, new LinkedList<>());
                    historyMap.get(key).addFirst(oldValue);
                }
                publishedMap.put(key, value);
            }
        };

        // תזמון המשימה להמשך ושמירתה בטיוטות
        ScheduledFuture<?> future = scheduler.schedule(publishTask, draftSeconds, TimeUnit.SECONDS);
        pendingDrafts.add(future);
    }

    //  סעיף ג': שליפת נתונים (get)
    public V get(K key) {
        return publishedMap.get(key);
    }

    //  סעיף ד': ביטול טיוטות (abort)
    public synchronized void abort() {
        for (ScheduledFuture<?> future : pendingDrafts) {
            future.cancel(false);
        }
        pendingDrafts.clear();
    }

    //  סעיף ה': ניקוי היסטוריה
    private void startHistoryCleanupTask() {
        scheduler.scheduleAtFixedRate(() -> {
            for (LinkedList<V> history : historyMap.values()) {
                synchronized (history) {
                    while (history.size() > 3) {
                        history.removeLast(); // השארת 3 גרסאות בלבד
                    }
                }
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    //  סעיף ו': מחיקה מושהית (remove)
    public void remove(K key, boolean full) {
        Runnable removeTask = () -> {
            synchronized (this) {
                if (full) {
                    publishedMap.remove(key);
                    historyMap.remove(key);
                } else {
                    LinkedList<V> history = historyMap.get(key);
                    if (history == null || history.isEmpty()) {
                        publishedMap.remove(key);
                        historyMap.remove(key);
                    } else {
                        V previousValue = history.removeFirst();
                        publishedMap.put(key, previousValue); // חזרה לערך הקודם
                    }
                }
            }
        };

        // תזמון המחיקה
        ScheduledFuture<?> future = scheduler.schedule(removeTask, draftSeconds, TimeUnit.SECONDS);
        pendingDrafts.add(future);
    }

    //  סעיף ז': גיבוי שוטף ושחזור
    private void startBackupTask() {
        scheduler.scheduleAtFixedRate(() -> {
            synchronized (this) {
                backupMap = new ConcurrentHashMap<>(publishedMap);
            }
        }, 1, 1, TimeUnit.MINUTES);
    }

    public synchronized void rollback() {
        abort();
        publishedMap.clear();
        publishedMap.putAll(backupMap);
    }
}