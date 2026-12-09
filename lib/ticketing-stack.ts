import * as cdk from "aws-cdk-lib";
import * as lambdanode from "aws-cdk-lib/aws-lambda-nodejs";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as events from "aws-cdk-lib/aws-lambda-event-sources";
import * as destinations from "aws-cdk-lib/aws-lambda-destinations";
import * as sqs from "aws-cdk-lib/aws-sqs";
import * as sns from "aws-cdk-lib/aws-sns";
import * as subs from "aws-cdk-lib/aws-sns-subscriptions";
import * as dynamodb from "aws-cdk-lib/aws-dynamodb";
import { events as seedEvents } from "../seed/events";
import { generateBatch } from "../shared/util";
import * as custom from "aws-cdk-lib/custom-resources";
import { Construct } from "constructs";

export class TicketingStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Tables

    const eventsTable = new dynamodb.Table(this, "EventsTable", {
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      partitionKey: { name: "id", type: dynamodb.AttributeType.STRING },
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      tableName: "Events",
    });

    const ordersTable = new dynamodb.Table(this, "OrdersTable", {
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      partitionKey: { name: "orderId", type: dynamodb.AttributeType.NUMBER },
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      tableName: "Orders",
    });

    new custom.AwsCustomResource(this, "eventsddbInitData", {
      onCreate: {
        service: "DynamoDB",
        action: "batchWriteItem",
        parameters: {
          RequestItems: {
            [eventsTable.tableName]: generateBatch(seedEvents),
          },
        },
        physicalResourceId: custom.PhysicalResourceId.of("eventsddbInitData"),
      },
      policy: custom.AwsCustomResourcePolicy.fromSdkCalls({
        resources: [eventsTable.tableArn],
      }),
    });

    // Integration infrastructure

    const dlq = new sqs.Queue(this, "events-dlq", {
      receiveMessageWaitTime: cdk.Duration.seconds(6),
    });

    const ticketingTopic = new sns.Topic(this, "TicketingTopic", {
      displayName: "Ticketing topic",
    });

    const ordersQueue = new sqs.Queue(this, "OrdersQ", {
      receiveMessageWaitTime: cdk.Duration.seconds(10),
    });

    const eventsQueue = new sqs.Queue(this, "FailedEventsQ", {
      receiveMessageWaitTime: cdk.Duration.seconds(10),
      deadLetterQueue: { queue: dlq, maxReceiveCount: 1},
    })



    // Lambda functions

    const lambdaA = new lambdanode.NodejsFunction(this, "lambdaA", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaA.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      retryAttempts: 0,
      environment: {
        TABLE_NAME: eventsTable.tableName,
        REGION: "eu-west-1",
      },
    });

    const lambdaB = new lambdanode.NodejsFunction(this, "lambdaB", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaB.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      retryAttempts: 0,
      environment: {
        REGION: "eu-west-1",
      },
    });

    const lambdaC = new lambdanode.NodejsFunction(this, "lambdaC", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaC.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      environment: {
        REGION: "eu-west-1",
        TABLE_NAME: ordersTable.tableName,
      },
    });

    const lambdaD = new lambdanode.NodejsFunction(this, "lambdaD", {
      runtime: lambda.Runtime.NODEJS_22_X,
      entry: `${__dirname}/../lambdas/lambdaD.ts`,
      timeout: cdk.Duration.seconds(15),
      memorySize: 128,
      environment: {
        REGION: "eu-west-1",
      },
    });

    stream: dynamodb.StreamViewType.NEW_IMAGE,

    lambdaD.addEventSource(
      new events.DynamoEventSource(ordersTable, {
        startingPosition: lambda.StartingPosition.LATEST,
      })
    );

    const rejectedVenueEventSource = new events.SqsEventSource(dlq, {
      batchSize: 5,
      maxBatchingWindow: cdk.Duration.seconds(10),
    });

    lambdaB.addEventSource(rejectedVenueEventSource);

    const ordersEventSource = new events.SqsEventSource(ordersQueue, {
      batchSize: 5, 
      maxBatchingWindow: cdk.Duration.seconds(5),
    });
    lambdaC.addEventSource(ordersEventSource)

    

    // Subscriptions

    ticketingTopic.addSubscription(
      new subs.LambdaSubscription(lambdaA, {
        filterPolicy: {
          event_Type: sns.SubscriptionFilter.stringFilter({
            allowlist: ["Concert", "Comedy", "Sport"]
          })
        }
      })
    );

    ticketingTopic.addSubscription(new subs.SqsSubscription(ordersQueue));


    // Permissions

    eventsTable.grantReadWriteData(lambdaA);
    eventsTable.grantReadData(lambdaB);

    // Output

    new cdk.CfnOutput(this, "TicketingTopicArn", {
      value: ticketingTopic.topicArn,
    });
  }
}
