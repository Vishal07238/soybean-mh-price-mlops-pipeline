import boto3
import logging
import json

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    glue = boto3.client('glue')
    
    try:
        # Extract Bucket and File info from the S3 event
        bucket = event['Records'][0]['s3']['bucket']['name']
        key = event['Records'][0]['s3']['object']['key']
        
        logger.info(f"Detected new file: s3://{bucket}/{key}")
        
        # Check for valid file extensions
        if not (key.endswith('.csv') or key.endswith('.json')):
            logger.info(f"Skipping non-data file: {key}")
            return {'statusCode': 200, 'body': 'Not a data file, no action taken.'}

        # The exact name of your Glue ETL job
        job_name = 'soybean-mh-cleaning-job' 
        
        # Trigger the Glue Job
        response = glue.start_job_run(
            JobName=job_name,
            Arguments={
                '--s3_input_path': f"s3://{bucket}/{key}",
                '--trigger_source': 'lambda_automation'
            }
        )
        
        job_run_id = response['JobRunId']
        logger.info(f"Successfully triggered Glue Job: {job_name} with RunID: {job_run_id}")
        
        return {
            'statusCode': 200,
            'body': json.dumps(f"Started Glue Job: {job_run_id}")
        }

    except Exception as e:
        logger.error(f"Error triggering Glue job: {str(e)}")
        raise e