# Frequently asked questions on the Disruptor

### 为什么称作 Disruptor?

有两个原因。首先我们想与这个领域的一些共识区分，因为我们认为它们是错误的。但是老实说我们无法拒绝这个诱惑；当时有一些关于Phaser（移相器）在Java中的讨论，年轻的朋友未必了解，Phaser和破坏者（Disruptor）分别是联邦和克林贡在星际迷航中的武器。

### 交换的条目严格遵守先进先出吗？

是的所有交换的条目都遵循获得的Sequence严格遵守先进先出。

### 有为了性能而削弱一致性的结构吗？

没有，当sequence发布后，所有事件的变化马上会对RingBuffer的EventProcessor可见。这是低延迟的关键。


### 当多个消费者的情况如何使每个事件只消费一次？

有两个办法，第一个是使用Workerpool。第二个是用‘简易’版EventHandler如下。

如果我们有四个handlers，分配序数给每个，消费者只需做序数与序列号的取模运算然后与之序数做比较。


    public final class MyHandler implements EventHandler<ValueEvent>
    {
        private final long ordinal;
        private final long numberOfConsumers;
    
        public MyHandler(final long ordinal, final long numberOfConsumers)
        {
            this.ordinal = ordinal;
            this.numberOfConsumers = numberOfConsumers;
        }
    
        public void onEvent(final ValueEvent entry, final long sequence, final boolean onEndOfBatch)
        {
            if ((sequence % numberOfConsumers) == ordinal)
            {
                // Process the event
            }
        }
    }

有的人会有疑问，如果一个消费者在一个事物花费过多时间，它会阻止所有后面的事务。技术上来说这是可能的，但是你应该考虑到后面的批处理效力。这样的配置下并发开销非常小，你会发现小的拖延与队列化的解决方案对比使非常小的。

### 如何设置ring buffer的大小？

对于高性能的ring buffer和它的内容来说，在不同的线程中交流，它最好能放在L3 CPU cache里。如果ring buffer是在重放的情况下使用，例如市场数据或网络恢复，它可以更大一些，当然由于缓存未中这会导致一些性能下降

