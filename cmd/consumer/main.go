package main

import (
	"fmt"
	"log"
	"time"

	ingestkinesis "linxio-platform/kinesis/v2/internal/ingest/kinesis"

	"github.com/aws/aws-sdk-go/aws"

	awskinesis "github.com/aws/aws-sdk-go/service/kinesis"
)

func main() {
	endpoint := "http://localhost:4567"

	client, err := ingestkinesis.NewClient(endpoint)
	if err != nil {
		log.Fatalf("Client init failed: %v", err)
	}

	streamName := "device-packets"

	_, err = client.K.CreateStream(&awskinesis.CreateStreamInput{
		StreamName: aws.String(streamName),
		ShardCount: aws.Int64(1),
	})

	if err != nil {
		log.Printf("Create stream : %v (ignoring if already exists)", err)
	} else {
		log.Printf("Created stream: %s", streamName)
		time.Sleep(800 * time.Millisecond)
	}

	// Read Record 

	desc, err := client.K.DescribeStream(&awskinesis.DescribeStreamInput{
		StreamName: aws.String(streamName),
	})

	if err != nil {
		log.Fatalf("describe stream failed: %v", err)
	}

	shardId := *desc.StreamDescription.Shards[0].ShardId

	it, err := client.K.GetShardIterator(&awskinesis.GetShardIteratorInput{
		StreamName: aws.String(streamName),
		ShardId: aws.String(shardId),
		ShardIteratorType: aws.String("TRIM_HORIZON"),
	})

	if err != nil {
		log.Fatalf("get shards iterator failed: %v", err)
	}

	records, err := client.K.GetRecords(&awskinesis.GetRecordsInput{
		ShardIterator: it.ShardIterator,
		Limit: aws.Int64(10),
	})

	if err != nil {
		log.Fatalf("Failed to get records from stream: %v", err)
	}

	fmt.Printf("📦 records: %d\n", len(records.Records))

	for _, r := range records.Records {
		msg, err := ingestkinesis.DecodeRecord(r.Data)
		if err != nil {
			log.Printf("bad record: %v raw=%s", err, string(r.Data))
			continue
		}
		log.Printf("msg => device=%d payload=%s", msg.DeviceID, msg.Payload)
	}
}