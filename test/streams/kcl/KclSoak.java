// KclSoak consumes a table's DynamoDB stream with the Kinesis Client
// Library 1.x through the DynamoDB Streams Kinesis Adapter (the consumer
// AWS documents for DynamoDB Streams), against dynafdb, and appends one
// line per record to a log for test/streams/verify.py:
//
//   <unix ms>\t<shard id>\t<sequence number>\t<event name>\t<pk>\t<n of NewImage>
//
// Leases and checkpoints go to a DynamoDB table of the same endpoint (named
// after the application). Every batch is checkpointed after it is logged,
// so a restarted worker replays at most the batch in flight; a shard that
// ends (TERMINATE: its generation was split or closed) is checkpointed at
// SHARD_END so that KCL starts its children. CloudWatch metrics are off.
//
// Usage: java -cp 'lib/*:classes' KclSoak <endpoint> <table> <application> <log> <worker id>
// The log line "KCLSOAK shards <n> <ids>" is printed when the set of shards
// being processed changes.

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDB;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClientBuilder;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBStreams;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBStreamsClientBuilder;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.streamsadapter.AmazonDynamoDBStreamsAdapterClient;
import com.amazonaws.services.dynamodbv2.streamsadapter.StreamsWorkerFactory;
import com.amazonaws.services.dynamodbv2.streamsadapter.model.RecordAdapter;
import com.amazonaws.services.kinesis.clientlibrary.interfaces.v2.IRecordProcessor;
import com.amazonaws.services.kinesis.clientlibrary.interfaces.v2.IRecordProcessorFactory;
import com.amazonaws.services.kinesis.clientlibrary.lib.worker.InitialPositionInStream;
import com.amazonaws.services.kinesis.clientlibrary.lib.worker.KinesisClientLibConfiguration;
import com.amazonaws.services.kinesis.clientlibrary.lib.worker.ShutdownReason;
import com.amazonaws.services.kinesis.clientlibrary.lib.worker.Worker;
import com.amazonaws.services.kinesis.clientlibrary.types.InitializationInput;
import com.amazonaws.services.kinesis.clientlibrary.types.ProcessRecordsInput;
import com.amazonaws.services.kinesis.clientlibrary.types.ShutdownInput;
import com.amazonaws.services.kinesis.metrics.impl.NullMetricsFactory;
import com.amazonaws.services.kinesis.metrics.interfaces.MetricsLevel;
import com.amazonaws.services.kinesis.model.Record;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.Executors;

public class KclSoak {
    static PrintWriter out;
    static final TreeSet<String> active = new TreeSet<>();

    static synchronized void log(String line) {
        out.println(line);
        out.flush();
    }

    static void shards(String id, boolean add) {
        synchronized (active) {
            if (add) active.add(id); else active.remove(id);
            System.out.println("KCLSOAK shards " + active.size() + " " + active);
        }
    }

    static class Processor implements IRecordProcessor {
        String shard;

        public void initialize(InitializationInput in) {
            shard = in.getShardId();
            shards(shard, true);
        }

        public void processRecords(ProcessRecordsInput in) {
            long now = System.currentTimeMillis();
            for (Record r : in.getRecords()) {
                com.amazonaws.services.dynamodbv2.model.Record rec = ((RecordAdapter) r).getInternalObject();
                Map<String, AttributeValue> keys = rec.getDynamodb().getKeys();
                Map<String, AttributeValue> img = rec.getDynamodb().getNewImage();
                String n = img != null && img.get("n") != null ? img.get("n").getN() : "-";
                log(now + "\t" + shard + "\t" + rec.getDynamodb().getSequenceNumber() + "\t" + rec.getEventName() + "\t" + keys.get("pk").getS() + "\t" + n);
            }
            try {
                in.getCheckpointer().checkpoint();
            } catch (Exception e) {
                System.out.println("KCLSOAK checkpoint " + shard + ": " + e);
            }
        }

        public void shutdown(ShutdownInput in) {
            System.out.println("KCLSOAK shutdown " + shard + " " + in.getShutdownReason());
            if (in.getShutdownReason() == ShutdownReason.TERMINATE) {
                try {
                    in.getCheckpointer().checkpoint(); // SHARD_END: the children start
                } catch (Exception e) {
                    System.out.println("KCLSOAK checkpoint at end " + shard + ": " + e);
                }
            }
            shards(shard, false);
        }
    }

    public static void main(String[] args) throws IOException {
        String endpoint = args[0], table = args[1], app = args[2], logPath = args[3], worker = args[4];
        out = new PrintWriter(new FileWriter(logPath, true));
        AWSStaticCredentialsProvider creds = new AWSStaticCredentialsProvider(new BasicAWSCredentials("x", "x"));
        EndpointConfiguration ec = new EndpointConfiguration(endpoint, "us-east-1");
        AmazonDynamoDB ddb = AmazonDynamoDBClientBuilder.standard().withEndpointConfiguration(ec).withCredentials(creds).build();
        AmazonDynamoDBStreams streams = AmazonDynamoDBStreamsClientBuilder.standard().withEndpointConfiguration(ec).withCredentials(creds).build();
        String arn = ddb.describeTable(table).getTable().getLatestStreamArn();
        System.out.println("KCLSOAK stream " + arn);
        AmazonDynamoDBStreamsAdapterClient adapter = new AmazonDynamoDBStreamsAdapterClient(streams);
        KinesisClientLibConfiguration cfg = new KinesisClientLibConfiguration(app, arn, creds, worker)
                .withInitialPositionInStream(InitialPositionInStream.TRIM_HORIZON)
                .withMaxRecords(1000)
                .withIdleTimeBetweenReadsInMillis(500)
                .withParentShardPollIntervalMillis(1000)
                .withShardSyncIntervalMillis(5000)
                .withFailoverTimeMillis(10000)
                .withMetricsLevel(MetricsLevel.NONE)
                .withRegionName("us-east-1");
        IRecordProcessorFactory factory = Processor::new;
        Worker w = StreamsWorkerFactory.createDynamoDbStreamsWorker(factory, cfg, adapter, ddb, new NullMetricsFactory(), Executors.newCachedThreadPool());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("KCLSOAK stopping");
            w.shutdown();
            out.flush();
        }));
        w.run();
    }
}
