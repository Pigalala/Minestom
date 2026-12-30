package net.minestom.server.registry;

import net.kyori.adventure.key.Key;
import net.minestom.server.codec.Codec;
import net.minestom.server.network.ConnectionState;
import net.minestom.server.network.packet.server.CachedPacket;
import net.minestom.server.network.packet.server.configuration.RegistryDataPacket;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DynamicRegistryConcurrencyTest {

    private static final List<Key> EXISTING = IntStream.range(0, 8)
            .mapToObj(i -> Key.key("test", "existing" + i))
            .toList();

    @Test
    public void lookupsSeeExistingEntriesWhileRegistering() throws InterruptedException {
        readWhileWriting(registry -> {
            for (int id = 0; id < EXISTING.size(); id++) {
                final Key key = EXISTING.get(id);
                final String value = registry.get(key);
                assertNotNull(value);
                assertNotNull(registry.get(id));
                assertNotNull(registry.getPack(id));
                final RegistryKey<String> registryKey = registry.getKey(key);
                assertNotNull(registryKey);
                assertNotNull(registry.getKey(id));
                assertEquals(id, registry.getId(registryKey));
                assertNotNull(registry.getKey("value" + id));
            }
        });
    }

    @Test
    public void iteratingWhileRegistering() throws InterruptedException {
        readWhileWriting(registry -> {
            for (RegistryKey<String> key : registry.keys()) assertNotNull(key);
            for (String value : registry.values()) assertNotNull(value);
        });
    }

    @Test
    public void registryDataPacketIsNotStaleAfterOverlappingRegistration() throws InterruptedException {
        final CountDownLatch encoding = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Codec<String> codec = Codec.STRING.transform(value -> value, value -> {
            encoding.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            return value;
        });
        final DynamicRegistry<String> registry = DynamicRegistry.create(Key.key("test", "strings"), codec);
        registry.register("test:first", "first");
        final CachedPacket packet = (CachedPacket) registry.registryDataPacket(Registries.vanilla(), true);

        final Thread reader = Thread.ofPlatform().start(() -> packet.packet(ConnectionState.CONFIGURATION));
        assertTrue(encoding.await(10, TimeUnit.SECONDS));
        final Thread writer = Thread.ofPlatform().start(() -> registry.register("test:second", "second"));
        writer.join(Duration.ofMillis(500)); // Returns early if registering does not wait for the encoding
        release.countDown();
        reader.join();
        writer.join();

        final var data = (RegistryDataPacket) packet.packet(ConnectionState.CONFIGURATION);
        assertEquals(List.of("test:first", "test:second"),
                data.entries().stream().map(RegistryDataPacket.Entry::id).toList());
    }

    // Readers always look at a registry which is being appended to and overwritten by this thread.
    private static void readWhileWriting(Consumer<DynamicRegistry<String>> read) throws InterruptedException {
        final AtomicReference<DynamicRegistry<String>> current = new AtomicReference<>(seeded());
        final AtomicBoolean running = new AtomicBoolean(true);
        final Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        final List<Thread> readers = IntStream.range(0, 4).mapToObj(_ -> Thread.ofPlatform().start(() -> {
            while (running.get() && failures.isEmpty()) {
                try {
                    read.accept(current.get());
                } catch (Throwable e) {
                    failures.add(e);
                }
            }
        })).toList();

        for (int round = 0; round < 500 && failures.isEmpty(); round++) {
            final DynamicRegistry<String> registry = seeded();
            current.set(registry);
            for (int i = 0; i < 200; i++) {
                registry.register(Key.key("test", "added" + i), "added" + i);
                final int existing = i % EXISTING.size();
                registry.register(EXISTING.get(existing), "value" + existing);
            }
        }
        running.set(false);
        for (Thread reader : readers) reader.join();
        if (!failures.isEmpty()) throw new AssertionError("Concurrent read failed", failures.peek());
    }

    private static DynamicRegistry<String> seeded() {
        final DynamicRegistry<String> registry = DynamicRegistry.create(Key.key("test", "strings"));
        for (int i = 0; i < EXISTING.size(); i++) {
            registry.register(EXISTING.get(i), "value" + i);
        }
        return registry;
    }
}
