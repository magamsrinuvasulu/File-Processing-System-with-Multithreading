import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;

class FileProcessorTask implements Callable<Map<String, Object>> {
    private final Path filePath;
    private final AtomicInteger processedCount;
    private final AtomicInteger failedCount;

    public FileProcessorTask(Path filePath, AtomicInteger processedCount, AtomicInteger failedCount) {
        this.filePath = filePath;
        this.processedCount = processedCount;
        this.failedCount = failedCount;
    }

    @Override
    public Map<String, Object> call() {
        Map<String, Object> result = new HashMap<>();
        long startTime = System.currentTimeMillis();

        try {
            String fileName = filePath.getFileName().toString();
            result.put("filename", fileName);
            result.put("thread", Thread.currentThread().getName());

            long fileSize = Files.size(filePath);
            result.put("size_bytes", fileSize);

            List<String> lines = Files.readAllLines(filePath);
            result.put("line_count", lines.size());

            long wordCount = lines.stream()
                .flatMap(line -> Arrays.stream(line.split("\\s+")))
                .filter(word -> !word.isEmpty())
                .count();
            result.put("word_count", wordCount);

            if (!lines.isEmpty() && !lines.get(0).isEmpty()) {
                String[] words = lines.get(0).split("\\s+");
                if (words.length > 0) {
                    result.put("sample_word", words[0]);
                }
            }

            // Simulate processing time based on file size
            Thread.sleep(Math.min(fileSize / 1024, 100));

            long endTime = System.currentTimeMillis();
            result.put("processing_time_ms", endTime - startTime);
            result.put("status", "SUCCESS");

            int count = processedCount.incrementAndGet();
            result.put("processed_number", count);

        } catch (Exception e) {
            result.put("status", "ERROR");
            result.put("error", e.getMessage());
            result.put("processing_time_ms", System.currentTimeMillis() - startTime);
            // FIX: previously nothing ever recorded a failure at the point of
            // failure, which caused the caller's progress loop to hang forever
            // whenever a file errored out. Count it here, immediately.
            failedCount.incrementAndGet();
        }

        return result;
    }
}

class FileProcessingManager {
    private final ExecutorService threadPool;
    private final BlockingQueue<Path> fileQueue;
    private final List<Future<Map<String, Object>>> futures;
    private final AtomicInteger processedFiles;
    private final AtomicInteger failedFiles;
    private long totalProcessingTime;
    private long totalFilesSize;

    public FileProcessingManager(int threadPoolSize) {
        this.threadPool = Executors.newFixedThreadPool(threadPoolSize);
        this.fileQueue = new LinkedBlockingQueue<>();
        this.futures = new CopyOnWriteArrayList<>();
        this.processedFiles = new AtomicInteger(0);
        this.failedFiles = new AtomicInteger(0);
        this.totalProcessingTime = 0;
        this.totalFilesSize = 0;
    }

    public void processDirectory(String directoryPath) throws IOException, InterruptedException {
        System.out.println("Starting directory processing: " + directoryPath);

        List<Path> files = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(Paths.get(directoryPath))) {
            paths.filter(Files::isRegularFile)
                 .filter(path -> path.toString().endsWith(".txt") ||
                                 path.toString().endsWith(".csv") ||
                                 path.toString().endsWith(".log"))
                 .forEach(files::add);
        }

        System.out.println("Found " + files.size() + " files to process");

        if (files.isEmpty()) {
            System.out.println("No files found to process!");
            return;
        }

        fileQueue.addAll(files);

        startProcessing();
        awaitCompletion();
        generateReport();
    }

    private void startProcessing() {
        System.out.println("Starting file processing with " + threadPool.toString());

        while (!fileQueue.isEmpty()) {
            Path file = fileQueue.poll();
            if (file != null) {
                Callable<Map<String, Object>> task = new FileProcessorTask(file, processedFiles, failedFiles);
                Future<Map<String, Object>> future = threadPool.submit(task);
                futures.add(future);
            }
        }
    }

    private void awaitCompletion() throws InterruptedException {
        int totalTasks = futures.size();
        System.out.println("Total tasks submitted: " + totalTasks);

        while (processedFiles.get() + failedFiles.get() < totalTasks) {
            int progress = processedFiles.get() + failedFiles.get();
            double percentage = totalTasks == 0 ? 100.0 : (double) progress / totalTasks * 100;

            System.out.printf("Progress: %d/%d (%.1f%%)%n", progress, totalTasks, percentage);

            Thread.sleep(1000);
        }

        for (Future<Map<String, Object>> future : futures) {
            try {
                Map<String, Object> result = future.get();
                updateStatistics(result);
            } catch (ExecutionException e) {
                // Only reachable for an uncaught Throwable escaping the task,
                // since FileProcessorTask already handles its own Exceptions.
                failedFiles.incrementAndGet();
                System.out.println("Task failed: " + e.getCause().getMessage());
            }
        }
    }

    private void updateStatistics(Map<String, Object> result) {
        if ("SUCCESS".equals(result.get("status"))) {
            totalProcessingTime += (Long) result.get("processing_time_ms");
            totalFilesSize += (Long) result.get("size_bytes");
        }
    }

    private void generateReport() {
        int total = processedFiles.get() + failedFiles.get();

        System.out.println("\n=== FILE PROCESSING REPORT ===");
        System.out.println("Total files processed: " + processedFiles.get());
        System.out.println("Failed files: " + failedFiles.get());

        // FIX: guard against a divide-by-zero / NaN when nothing ran.
        if (total > 0) {
            System.out.println("Success rate: " +
                String.format("%.1f%%", (double) processedFiles.get() / total * 100));
        } else {
            System.out.println("Success rate: N/A (no files)");
        }

        System.out.println("Total processing time: " + totalProcessingTime + " ms");
        System.out.println("Total files size: " + formatFileSize(totalFilesSize));

        if (processedFiles.get() > 0) {
            System.out.println("Average processing time: " +
                totalProcessingTime / processedFiles.get() + " ms/file");
            System.out.println("Average file size: " +
                formatFileSize(totalFilesSize / processedFiles.get()));
        }

        System.out.println("\nThread Pool Statistics:");
        System.out.println("Pool size: " + ((ThreadPoolExecutor) threadPool).getPoolSize());
        System.out.println("Active threads: " + ((ThreadPoolExecutor) threadPool).getActiveCount());
        System.out.println("Completed tasks: " + ((ThreadPoolExecutor) threadPool).getCompletedTaskCount());
    }

    private String formatFileSize(long bytes) {
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f KB", bytes / 1024.0);
        if (bytes < 1024 * 1024 * 1024) return String.format("%.1f MB", bytes / (1024.0 * 1024));
        return String.format("%.1f GB", bytes / (1024.0 * 1024 * 1024));
    }

    public void shutdown() {
        threadPool.shutdown();
        try {
            if (!threadPool.awaitTermination(60, TimeUnit.SECONDS)) {
                threadPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            threadPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
        System.out.println("Thread pool shutdown completed.");
    }
}

class ProducerConsumerExample {
    private final BlockingQueue<String> queue = new LinkedBlockingQueue<>(10);

    class FileProducer implements Runnable {
        private final List<String> files;

        public FileProducer(List<String> files) {
            this.files = files;
        }

        @Override
        public void run() {
            try {
                for (String file : files) {
                    queue.put(file);
                    System.out.println("Producer added: " + file + " (Queue size: " + queue.size() + ")");
                    Thread.sleep(100);
                }
                queue.put("END");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    class FileConsumer implements Runnable {
        private final String name;
        private int filesProcessed = 0;

        public FileConsumer(String name) {
            this.name = name;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    String file = queue.take();

                    if ("END".equals(file)) {
                        queue.put("END"); // let other consumers see it too
                        break;
                    }

                    processFile(file);
                    filesProcessed++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.out.println(name + " processed " + filesProcessed + " files");
        }

        private void processFile(String file) throws InterruptedException {
            System.out.println(name + " processing: " + file);
            Thread.sleep(200);
        }
    }

    public void runExample() throws InterruptedException {
        List<String> files = Arrays.asList(
            "file1.txt", "file2.txt", "file3.txt", "file4.txt",
            "file5.txt", "file6.txt", "file7.txt", "file8.txt"
        );

        Thread producer = new Thread(new FileProducer(files), "Producer");
        Thread consumer1 = new Thread(new FileConsumer("Consumer-1"), "Consumer-1");
        Thread consumer2 = new Thread(new FileConsumer("Consumer-2"), "Consumer-2");
        Thread consumer3 = new Thread(new FileConsumer("Consumer-3"), "Consumer-3");

        producer.start();
        consumer1.start();
        consumer2.start();
        consumer3.start();

        producer.join();
        consumer1.join();
        consumer2.join();
        consumer3.join();

        System.out.println("\nProducer-Consumer example completed!");
    }
}

public class Main {
    public static void main(String[] args) throws Exception {
        Scanner scanner = new Scanner(System.in);

        while (true) {
            System.out.println("\n=== MULTITHREADED FILE PROCESSING SYSTEM ===");
            System.out.println("1. Process Directory (Thread Pool)");
            System.out.println("2. Producer-Consumer Example");
            System.out.println("3. Exit");
            System.out.print("Enter your choice: ");

            String choice = scanner.nextLine().trim();

            switch (choice) {
                case "1": {
                    System.out.print("Enter directory path: ");
                    String dir = scanner.nextLine().trim();
                    System.out.print("Enter thread pool size (recommended: 4-8): ");
                    int poolSize = Integer.parseInt(scanner.nextLine().trim());

                    FileProcessingManager manager = new FileProcessingManager(poolSize);
                    try {
                        manager.processDirectory(dir);
                    } finally {
                        manager.shutdown();
                    }
                    break;
                }
                case "2":
                    new ProducerConsumerExample().runExample();
                    break;
                case "3":
                    System.out.println("Goodbye!");
                    scanner.close();
                    return;
                default:
                    System.out.println("Invalid choice, try again.");
            }
        }
    }
}
