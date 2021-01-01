# Getting the Disruptor

The Disruptor jar file is available from [Maven Central](http://search.maven.org/#search%7Cgav%7C1%7Cg%3A%22com.lmax%22%20AND%20a%3A%22disruptor%22) and can be integrated into your dependency manager of choice from there.

# 基本生产和消费事件

我们先看一个基本的认为例子，生产者传送一个long给消费者，消费者简单的打印值。首先我们将定义传输数据的Event。

```Java
public class LongEvent
{
    private long value;

    public void set(long value)
    {
        this.value = value;
    }
}
```

为了让Disruptor预分配这些事件，我们需要一个EventFactory来构造LongEvent。


```Java
import com.lmax.disruptor.EventFactory;

public class LongEventFactory implements EventFactory<LongEvent>
{
    public LongEvent newInstance()
    {
        return new LongEvent();
    }
}
```

我们将事件定义后要创建一个消费者来处理这些事件。在我们的案例中我们只需要将值输出到终端。


```Java
import com.lmax.disruptor.EventHandler;

public class LongEventHandler implements EventHandler<LongEvent>
{
    public void onEvent(LongEvent event, long sequence, boolean endOfBatch)
    {
        System.out.println("Event: " + event);
    }
}
```

我们需要事件的源，为了例子我们假设数据来自某I/O设备，例如网络或者文件，以ByteBuffer的形式。


### 用Translators发布

Disruptor 3.0纳入了Lambda风格的API来帮助开发者将复杂度封装到Ring Buffer中，所以在3.0之后推荐的发布消息方式是通过Event Publisher/Event Translator的API部分。例如：

```Java
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.EventTranslatorOneArg;

public class LongEventProducerWithTranslator
{
    private final RingBuffer<LongEvent> ringBuffer;
    
    public LongEventProducerWithTranslator(RingBuffer<LongEvent> ringBuffer)
    {
        this.ringBuffer = ringBuffer;
    }
    
    private static final EventTranslatorOneArg<LongEvent, ByteBuffer> TRANSLATOR =
        new EventTranslatorOneArg<LongEvent, ByteBuffer>()
        {
            public void translateTo(LongEvent event, long sequence, ByteBuffer bb)
            {
                event.set(bb.getLong(0));
            }
        };

    public void onData(ByteBuffer bb)
    {
        ringBuffer.publishEvent(TRANSLATOR, bb);
    }
}
```

这样处理方式的另一个好处的我们的translator代码可以被重构到一个单独的类并有单元测试独立测试。Disruptor提供多种接口 (EventTranslator, EventTranslatorOneArg, EventTranslatorTwoArg, etc.) 都可以实现为提供translator的类。这样做的可以使translators用静态类或者非捕获lambda在translation函数的参数表示并通过translator传送Ring Buffer。


### 用 Legacy API 发布

There is a more "raw" approach that we can use.

```Java
import com.lmax.disruptor.RingBuffer;

public class LongEventProducer
{
    private final RingBuffer<LongEvent> ringBuffer;

    public LongEventProducer(RingBuffer<LongEvent> ringBuffer)
    {
        this.ringBuffer = ringBuffer;
    }

    public void onData(ByteBuffer bb)
    {
        long sequence = ringBuffer.next();  // Grab the next sequence
        try
        {
            LongEvent event = ringBuffer.get(sequence); // Get the entry in the Disruptor
                                                        // for the sequence
            event.set(bb.getLong(0));  // Fill with data
        }
        finally
        {
            ringBuffer.publish(sequence);
        }
    }
}
```

最显见的是事件发布比普通的队列参与的更加深入。这是受事件预分配的驱动。它需要（在最底层）两阶段的处理来发布消息。例如认领ring buffer上的段位然后发布数据。另外一个需要做的事情时把发布逻辑包括在try/finally中。如果我们通过调用RingBuffer.next()认领了段位，我们必须发布这个sequence。如果没有的话会导致Disruptor的状态错误。更准确的说，在多发布者的情况下这回导致消费者停顿并只能重启以恢复。所以这就是为什么我们推荐使用上文中的EventTranslator API。

最后一个步骤是把所有的部分连接到一起。我们可以手动链接所有的部分，但是它有一点复杂，所以为了方便有一个提供的DSL。一些复杂的设置在DSL中不支持，但是它适合大部分的情形。



```Java
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.util.DaemonThreadFactory;
import java.nio.ByteBuffer;

public class LongEventMain
{
    public static void main(String[] args) throws Exception
    {
        // The factory for the event
        LongEventFactory factory = new LongEventFactory();

        // Specify the size of the ring buffer, must be power of 2.
        int bufferSize = 1024;

        // Construct the Disruptor
        Disruptor<LongEvent> disruptor = new Disruptor<>(factory, bufferSize, DaemonThreadFactory.INSTANCE);

        // Connect the handler
        disruptor.handleEventsWith(new LongEventHandler());

        // Start the Disruptor, starts all threads running
        disruptor.start();

        // Get the ring buffer from the Disruptor to be used for publishing.
        RingBuffer<LongEvent> ringBuffer = disruptor.getRingBuffer();

        LongEventProducer producer = new LongEventProducer(ringBuffer);

        ByteBuffer bb = ByteBuffer.allocate(8);
        for (long l = 0; true; l++)
        {
            bb.putLong(0, l);
            producer.onData(bb);
            Thread.sleep(1000);
        }
    }
}
```

### Using Java 8

Disruptor API的设计影响之一是Java 8的[函数式接口](http://docs.oracle.com/javase/8/docs/api/java/lang/FunctionalInterface.html)会作为Java Lambdas的类型声明。Disruptor API中大部分的接口适用函数式接口，所以自定义类可以替换成Lambda，减少很多八股代码。


```Java
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.util.DaemonThreadFactory;
import java.nio.ByteBuffer;

public class LongEventMain
{
    public static void main(String[] args) throws Exception
    {
        // Specify the size of the ring buffer, must be power of 2.
        int bufferSize = 1024;

        // Construct the Disruptor
        Disruptor<LongEvent> disruptor = new Disruptor<>(LongEvent::new, bufferSize, DaemonThreadFactory.INSTANCE);

        // Connect the handler
        disruptor.handleEventsWith((event, sequence, endOfBatch) -> System.out.println("Event: " + event));

        // Start the Disruptor, starts all threads running
        disruptor.start();

        // Get the ring buffer from the Disruptor to be used for publishing.
        RingBuffer<LongEvent> ringBuffer = disruptor.getRingBuffer();

        ByteBuffer bb = ByteBuffer.allocate(8);
        for (long l = 0; true; l++)
        {
            bb.putLong(0, l);
            ringBuffer.publishEvent((event, sequence, buffer) -> event.set(buffer.getLong(0)), bb);
            Thread.sleep(1000);
        }
    }
}
```

注意很多类(e.g. handler, translator)都不需要了。并且请注意 `publishEvent()` 的lambda只提到输入的参数。如果我们这样写的话：


```Java
ByteBuffer bb = ByteBuffer.allocate(8);
for (long l = 0; true; l++)
{
    bb.putLong(0, l);
    ringBuffer.publishEvent((event, sequence) -> event.set(bb.getLong(0)));
    Thread.sleep(1000);
}
```

这会建立一个捕获lambda，这意味着它会建立一个对象来持有 `ByteBuffer bb` ，因为它需要将之通过lambda传送到 `publishEvent()` 的调用。这会导致更多的垃圾（不必要的），所以如果低延迟是需求的话将buffer放入lambda的参数中是推荐的用法。

使用方法引用替换匿名lambda可以以下方式写。



```Java
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.util.DaemonThreadFactory;
import java.nio.ByteBuffer;

public class LongEventMain
{
    public static void handleEvent(LongEvent event, long sequence, boolean endOfBatch)
    {
        System.out.println(event);
    }

    public static void translate(LongEvent event, long sequence, ByteBuffer buffer)
    {
        event.set(buffer.getLong(0));
    }

    public static void main(String[] args) throws Exception
    {
        // Specify the size of the ring buffer, must be power of 2.
        int bufferSize = 1024;

        // Construct the Disruptor
        Disruptor<LongEvent> disruptor = new Disruptor<>(LongEvent::new, bufferSize, DaemonThreadFactory.INSTANCE);

        // Connect the handler
        disruptor.handleEventsWith(LongEventMain::handleEvent);

        // Start the Disruptor, starts all threads running
        disruptor.start();

        // Get the ring buffer from the Disruptor to be used for publishing.
        RingBuffer<LongEvent> ringBuffer = disruptor.getRingBuffer();

        ByteBuffer bb = ByteBuffer.allocate(8);
        for (long l = 0; true; l++)
        {
            bb.putLong(0, l);
            ringBuffer.publishEvent(LongEventMain::translate, bb);
            Thread.sleep(1000);
        }
    }
}
```

# 基本参数调试

使用上文的方式可以适配很多部署方案。然而如果你可以假设Disruptor运行的软硬件环境，你可以利用调试参数提升性能。有两种主要的调试参数，单一生产者vs多生产者和不同的等待策略。


## 单 vs. 多生产者

最好的提升性能的方式之一是遵守[单独写原则](http://mechanical-sympathy.blogspot.co.nz/2011/09/single-writer-principle.html)，这也适用于Disruptor。如果您的环境只有一个生产者线程生产事件到Disruptor，那么你可以利用这点来提升性能。

```Java
public class LongEventMain
{
    public static void main(String[] args) throws Exception
    {
        //.....
        // Construct the Disruptor with a SingleProducerSequencer
        Disruptor<LongEvent> disruptor = new Disruptor(
            factory, bufferSize, DaemonThreadFactory.INSTANCE, ProducerType.SINGLE, new BlockingWaitStrategy());
        //.....
    }
}
```

为了显示这种技巧可以获得多少的性能提升，我们可以设置生产种类[OneToOne performance test](../blob/master/src/perftest/java/com/lmax/disruptor/sequenced/OneToOneSequencedThroughputTest.java).  Tests run on i7 Sandy Bridge MacBook Air.



### Multiple Producer

    Run 0, Disruptor=26,553,372 ops/sec
    Run 1, Disruptor=28,727,377 ops/sec
    Run 2, Disruptor=29,806,259 ops/sec
    Run 3, Disruptor=29,717,682 ops/sec
    Run 4, Disruptor=28,818,443 ops/sec
    Run 5, Disruptor=29,103,608 ops/sec
    Run 6, Disruptor=29,239,766 ops/sec

### Single Producer

    Run 0, Disruptor=89,365,504 ops/sec
    Run 1, Disruptor=77,579,519 ops/sec
    Run 2, Disruptor=78,678,206 ops/sec
    Run 3, Disruptor=80,840,743 ops/sec
    Run 4, Disruptor=81,037,277 ops/sec
    Run 5, Disruptor=81,168,831 ops/sec
    Run 6, Disruptor=81,699,346 ops/sec

## Alternative Wait Strategies

Disruptor默认的等待策略是BlockingWaitStrategy。BlockingWaitStrategy内部用的是典型的锁和状态变量来管理线程唤醒。BlockingWaitStrategy是所有策略中最慢的，但对于CPU使用也是最保守的，它在很多不同的部署中有最一致的表现。然而，对于部署系统的了解可以让我们再一次进一步提升性能。


### [SleepingWaitStrategy](../blob/master/src/main/java/com/lmax/disruptor/SleepingWaitStrategy.Java)

像BlockingWaitStrategy，SleepingWaitStrategy试图保守利用CPU，用忙碌等待循环，但是在循环中调用[`LockSupport.parkNanos(1)`](http://docs.oracle.com/javase/7/docs/api/java/util/concurrent/locks/LockSupport.html#parkNanos(long))，在一个典型的Linux系统上它会暂停线程60µs左右。然而它的好处是生产者线程除了给计数器增值并不需要做别的事情，它不需要通知状态变量。但是这会导致事件从生产者到消费者线程的延迟会增加。这最好在不需要低延迟，但是希望对消费者线程低影响的情景下使用。这是一个通常在异步logging中使用的策略。


### [YieldingWaitStrategy](../blob/master/src/main/java/com/lmax/disruptor/YieldingWaitStrategy.Java)

YieldingWaitStrategy 是两个适合低延迟系统中的等待策略之一，可以牺牲CPU cycle来提升延迟。YieldingWaitStrategy可以忙碌等待sequence增值到合适的值。在循环中调用[`Thread.yield()`](http://docs.oracle.com/javase/7/docs/api/java/lang/Thread.html#yield())使其他等待的线程可以执行。这是在需要高性能并且Event Handler线程小于总逻辑核心的情况下推荐的等待策略。例如你有打开超线程。



### [BusySpinWaitStrategy](../blob/master/src/main/java/com/lmax/disruptor/BusySpinWaitStrategy.Java)

BusySpinWaitStrategy是性能最好的的等待策略，但是它对部属环境的限制也是最高的。这个等待策略应该被应用在Event Handler线程数少于机器的物理核心。例如超线程并未开启。


# 从Ring Buffer中清除对象

当数据通过Disruptor，对象可能存活时间长于期望。为了避免这种情况发生，有可能需要在处理事件后清扫。如果你有一个Event Handler，你可以在这个handler中清扫。如果你有一系列的Event Handlers，那么你可以有一个特殊的handler放在链的最后清扫对象。


```Java
class ObjectEvent<T>
{
    T val;

    void clear()
    {
        val = null;
    }
}

public class ClearingEventHandler<T> implements EventHandler<ObjectEvent<T>>
{
    public void onEvent(ObjectEvent<T> event, long sequence, boolean endOfBatch)
    {
        // Failing to call clear here will result in the 
        // object associated with the event to live until
        // it is overwritten once the ring buffer has wrapped
        // around to the beginning.
        event.clear(); 
    }
}

public static void main(String[] args)
{
    Disruptor<ObjectEvent<String>> disruptor = new Disruptor<>(
        () -> ObjectEvent<String>(), bufferSize, DaemonThreadFactory.INSTANCE);

    disruptor
        .handleEventsWith(new ProcessingEventHandler())
        .then(new ClearingObjectHandler());
}
```
