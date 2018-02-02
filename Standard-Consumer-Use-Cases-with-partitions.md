## Overview

Assumptions:
* using Message Hub operators with credentials stored in a Streams application configuration.
* Subscribing to a single topic with a JSON message.

There are three standard use patterns for Streams reading from Message Hub.

* **All partitions** - A single `MessageHubConsumer` invocation consumes all messages from all partitions in a topic.
* **Kafka consumer group** - Messages are automatically partitioned across multiple `MessageHubConsumer` invocations with failover support.
* **Assigned partitions** - Multiple `MessageHubConsumer` invocation with each invocation assigned specific partitions.

## All partitions

### Overview

* Single `MessageHubConsumer` consumes all messages from a topic regardless of the number of partitions.

### Details

Without a group identifier or partition specification the operator will consume all messages on a topic. No ordering is guaranteed across partitions. 

### Pros/Cons

* **Pro**: Simple.
* **Con**: Volume limited by single operator reading messages from all partitions. 
* **Con**: Delay in recovering from failure governed by operator restart time.

### Guaranteed processing

* Consistent region: Supported.
* Checkpointing: Not supported (?).

At least once processing of messages.
 * TODO/Question: How does `startPosition` factor into this?

### Operator configuration:

#### Parameters

**No** assignment of partitions or group identifier is configured through operator parameters or kafka properties.

#### Example
```
   stream<Json> Msgs = MessageHubConsumer() {
   param
       topic: 'PT';
       outputMessageAttributeName: 'jsonString';
   }
```

## Kafka consumer group

### Overview

* Multiple `MessageHubConsumer` operators reading from the same topic(s).
* Continual processing of messages from all partitions even in the face of failures.
* Messages may be processed by any operator (channel), thus no guarantees that a message with key `Ka` will be always processed by the same state.

### Pros/Cons

* **Pro**: High volume by having multiple operators reading messages in parallel from partitions. 
* **Pro**: Minimum delay in recovering from failure - partition reassigned to active operator rather than waiting for restart.
* **Pro**: No manual assignment of partitions, any number of operators will always correctly read all messages. 
* **Con**: Keyed messages may be handled by any operator after failure and reassignment.
    * Workaround by repartitioning by key in Streams application with abutting parallel region.

### Guaranteed processing

* Consistent region: Not supported. (as partitions can jump around operators, so consistent offsets could not be saved per operator).
* Checkpointing: Not supported (?).

Maintains continual processing of messages but after failure of an operator (or its PE/resource) processing of in-flight messages may be lost. So high-performance with potential to lose data.

### Details

`N` `MessageHubConsumer` operators within a single streams graph (using UDP or manually added to graph) have the same consumer group id (Kafka property `group.id`) accessing `M` partitions where (typically) `N <= M`.

Message Hub (Kafka) will:
 * automatically assign operators to partitions
 * reassign partitions during a failure

If a operator/resource `Cx` fails then while the operator is restarting messages in the partition previously assigned to `Cx` will continue to be consumed by Message Hub reassigning the partition to an existing operator `Cy`. When `Cx` recovers Message Hub will reassign partitions.

More operators than partitions can be used (`N > M`) with `N-M` operators being idle until a failure occurs and they get (potentially) reassigned by Message Hub.

Examples with six partitions:
* Three operators:
  * each will pickup 2 partitions (1/3 messages assuming even distribution) during normal operation
  * upon a failure of an operator:
     * then the six partitions will be distributed across the remaining two operators, each with three.
     * once the operator restarts partitions will again be distributed across the three operators.
* Six operators:
  * each will pickup 1 partition (1/6 messages assuming even distribution) during normal operation
  * upon a failure of an operator:
     * then the six partitions will be distributed across the remaining five operators, one operator will have two partitions, the others one.
     * once the operator restarts partitions will again be distributed across the six operators, with one partition each.
* Seven operators:
  * six operators will pick up a partition each, one operator will be idle.
  * upon a failure of an operator processing messages:
     * The idle operator will pick up the partition for the failed operator.
     * when the operator restarts it will remain idle as the next operator to pick up a failure.

### Operator configuration:

#### Config placement

Invocations of `MessageHubConsumer` should be exlocated from each other (separate PEs) to ensure upon failure multiple consumers are not taken out.

#### Parameters

* `kafka.properties`: Points to a file containing the Kafka `group.id` with the consumer group.

**No** assignment of partitions is configured through operator parameters or kafka properties.

#### Multiple copies

* Create an composite containing `MessageHubConsumer` invocation
* Annotate composite invocation with parallel with width `N` (e.g. `width=3` to handle 6 partitions).

or

* Invoke `M` copies of the operator.

#### Example
```
public composite Group() {
graph
   @parallel(width=3)
   () as G = Reader() {
   config placement: partitionExlocation("a");
   }
}

public composite Reader() {
  graph
   stream<Json> Msgs = MessageHubConsumer() {
   param
       topic: 'PT';
       outputMessageAttributeName: "jsonString";
       propertiesFile: getThisToolkitDir() + "/etc/group.properties";
   }

   () as X = Custom(Msgs) {
   } 
}
```

Kafka properties file named `group.properties` and stored in the `etc` folder of the toolkit containing the `Reader` composite:
```
group.id=MyGroup
```

## Assigned partitions
### Overview
* Multiple `MessageHubConsumer` operators reading from the same topic(s).
* Each operator assigned a specific set of partitions.
* With keyed partitions guarantee that a key is always processed by the same sub-flow/channel.
### Details
Each operator is uniquely assigned a subset of the topic's partitions, so that all partitions are covered by the set of operators reasoning.

### Pros/Cons

* **Pro**: High volume by having multiple operators reading messages in parallel from partitions.
* **Pro**: Keyed messages consistently processed by the same source operator and downstream flow (channel in UDP) so for example can build up state for single customer (key) in single channel.
* **Con**: Need to manually assign partitions:
   * Potential to configure and miss partitions leading to missing data
   * Only 1-1 is a simple case
   * Need to refactor SPL code if using UDP and not 1-1 (e.g. with 12 partitions code for 6 operators is different to 4).
   * Changing width on UDP region might break application (missed messages).
* **Con**: Delay in recovering from failure governed by operator restart time.

### Guaranteed processing

* Consistent region: Supported.
* Checkpointing: Not supported (?).

At least once processing.

With periodic consistent region and UDP:
 * region per channel - reachability of `MessageHubConsumer` operators is limited to the channel.
 * single region
     * reachability of `MessageHubConsumer` operators is a single region, i.e. there is downstream processing after the parallel region that joins the outputs.
     * consistent annotation is on the composite containing parallel region.

With operator driven (`MessageHubConsumer` parameter triggerCount) and UDP:
 * region per channel - reachability of `MessageHubConsumer` operators is limited to the channel.
(single region is not supported as only a single source operator can drive the region, and in a UDP setting all source operators have the same configuraton). 

With manual invocation (e.g. explicitly invoke six operators with their own unique partition(s)) then any consistent region setup can be created, subject to the limitation of a region can only have a single operator driven source. 
https://www.ibm.com/support/knowledgecenter/SSCRJU_4.2.1/com.ibm.streams.ref.doc/doc/consistentannotation.html

### Operator configuration:

#### Parameters

* `partition` - Set to the specific partition to monitor
    * With manual invocation of multiple operators partitions are explicitly defined, e.g. `partition: 1,2;`
    * With UDP `getChannel()` can be used, e.g. simple case of 1-1 channel to partition: `partition: getChannel();`


**No** assignment of group identifier is configured through operator parameters or kafka properties.

#### Multiple copies

* Create an composite containing `MessageHubConsumer` invocation
* Set `partition` operator parameter based upon `getChannel()`
* Annotate composite invocation with parallel with width `N` (e.g. `width=6` to handle 6 partitions).

or

* Invoke `M` copies of the operator.
* Set `partition` operator parameter for each operator so that all partitions are consumed once and once only by the M operators.

##### Example

Example with a two topic partitions and a dedicated (assigned) `MessageHubConsumer` operator for each partition.

```
public composite Part() {
graph
   @parallel(width=2)
   () as G = PartReader() {
   config placement: partitionExlocation("a");
   }
}

public composite PartReader() {
  graph
   stream<Json> Msgs = MessageHubConsumer() {
   param
       topic: 'PT';
       partition: getChannel();
       outputMessageAttributeName: "jsonString";
   }

   () as X = Custom(Msgs) {
   } 
}
```

Example with six partitions and three operators taking two partitions each using UDP.

Note code is brittle to changes to number of partitions and parallel width:
* two partitions must be specified by separate expressions, so `Part2Reader` only subscribes to two partitions so changing the width of the parallel region will break the code.
* odd number of partitions will break
```
public composite Part6() {
graph
   @parallel(width=3)
   () as G = Part2Reader() {
   config placement: partitionExlocation("a");
   }
}

public composite Part2Reader() {
  graph
   stream<Json> Msgs = MessageHubConsumer() {
   param
       topic: 'PT6';
       partition: getChannel(), getChannel() + getMaxChannels());
       outputMessageAttributeName: "jsonString";
   }

   () as X = Custom(Msgs) {
   } 
}
```
