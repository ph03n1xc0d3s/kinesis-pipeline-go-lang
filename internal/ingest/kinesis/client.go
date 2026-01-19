package kinesis

import (
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/kinesis"
)

type Client struct {
	K *kinesis.Kinesis
}

func NewClient(endpoint string) (*Client, error){
	cfg := &aws.Config{
		Region: aws.String("us-east-1"),
		Endpoint: aws.String(endpoint),
		Credentials: credentials.NewStaticCredentials("fake", "fake", ""),
		// Important for local endpoints
		DisableSSL: aws.Bool(true),
	}

	sess, err := session.NewSession(cfg)

	if err != nil {
		return nil, err
	}

	return &Client{
		K: kinesis.New(sess),
	}, nil
}