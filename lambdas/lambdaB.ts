import { SQSHandler } from "aws-lambda";
import { SQSBatchItemFailure } from "aws-lambda";
import { createDDbDocClient } from "/opt/db";
import { PutCommand } from "@aws-sdk/lib-dynamodb";

const ddbDocClient = createDDbDocClient();

export const handler: SQSHandler = async (event) => {
  console.log("Event ", JSON.stringify(event));
  const batchItemsFailures: SQSBatchItemFailure[] = [];
    for (const record of event.Records) {
      try {
        const recordBody = JSON.parse(record.body);
        await ddbDocClient.send(new PutCommand({
          TableName: process.env.TABLE_NAME,
          Item: recordBody,
        }));
      } catch (error) {
        console.log("Message $(record.messageId}failed: ", error);
        batchItemsFailures.push({ itemIdentifier: record.messageId});
      }
    }
    return { batchItemsFailures };
  };
