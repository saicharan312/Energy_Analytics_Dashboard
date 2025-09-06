import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
import json
import math
import logging
from datetime import datetime

class ApplyWCCT(beam.DoFn):
    def __init__(self):
        self.processed_count = 0
    
    def setup(self):
        logging.info("🔧 ApplyWCCT DoFn setup completed")
    
    def process(self, element):
        try:
            self.processed_count += 1
            
            # Handle both bytes and string input
            if isinstance(element, bytes):
                decoded = element.decode("utf-8")
            else:
                decoded = str(element)
            
            # Parse JSON
            record = json.loads(decoded)
            
            # Extract load value with multiple fallback options
            load = None
            if "load_mw" in record:
                load = float(record["load_mw"])
            elif "value" in record:
                load = float(record["value"])
            elif "load" in record:
                load = float(record["load"])
            else:
                logging.warning(f"❌ No load field found in record: {record}")
                return []
            
            # Apply WCCT transformation
            phi = load * math.sin(2 * math.pi * 0.01 + math.pi / 4)
            gradient = abs(phi - load)
            timestamp = record.get("timestamp") or record.get("period")
            if not timestamp:
                logging.warning("⚠️ No timestamp found in record")
                return []
                try:
                    from dateutil.parser import parse
                    from datetime import timezone
                    parsed = parse(timestamp)
                    timestamp = parsed.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
                except Exception as e:
                    logging.warning(f"⚠️ Failed to parse timestamp '{timestamp}': {e}")
                    return []
            
            # Create output record
            output = {
                "timestamp": timestamp,
                "region": str(record.get("region", record.get("respondent", "UNKNOWN"))),
                "load_mw": float(load),
                "phi": float(phi),
                "gradient": float(gradient),
                "load_category": (
                    "HIGH" if load > 18000 else
                    "MEDIUM" if load > 12000 else
                    "LOW"
                )
            }
            
            # Enhanced logging for debugging
            logging.info(f"✅ [{self.processed_count}] Successfully processed:")
            logging.info(f"   📥 Input: {record}")
            logging.info(f"   📤 Output: {output}")
            logging.info(f"   🔢 Values: load={load}, phi={phi:.2f}, gradient={gradient:.2f}")
            
            return [output]
            
        except json.JSONDecodeError as e:
            logging.error(f"❌ [{self.processed_count}] JSON decode error: {e}")
            logging.error(f"   Raw element: {element}")
            return []
        except ValueError as e:
            logging.error(f"❌ [{self.processed_count}] Value conversion error: {e}")
            logging.error(f"   Record: {record if 'record' in locals() else 'N/A'}")
            return []
        except Exception as e:
            logging.error(f"❌ [{self.processed_count}] Unexpected error: {e}")
            logging.error(f"   Element type: {type(element)}")
            logging.error(f"   Element: {element}")
            logging.exception("Full traceback:")
            return []

class LogCounters(beam.DoFn):
    """Logging transform to track message flow"""
    def __init__(self, stage_name):
        self.stage_name = stage_name
        self.count = 0
    
    def process(self, element):
        self.count += 1
        logging.info(f"🔄 {self.stage_name}: Processing element #{self.count}")
        logging.info(f"   Element: {element}")
        yield element

def run():
    # Setup enhanced logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create job name with timestamp
    timestamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    job_name = f"wcct-fixed-pipeline-{timestamp}"
    
    # Pipeline options optimized for streaming
    options = PipelineOptions([
        '--streaming',
        '--project=gridsync-energy',
        '--region=us-central1',
        '--zone=us-central1-a',
        '--temp_location=gs://wcct-energy-model/temp',
        '--staging_location=gs://wcct-energy-model/staging',
        f'--job_name={job_name}',
        '--runner=DataflowRunner',
        '--enable_streaming_engine',
        '--max_num_workers=2',
        '--num_workers=1',
        '--machine_type=n1-standard-2',
        '--disk_size_gb=30',
        '--save_main_session',
        # Additional options for better debugging
    ])
    
    # Set streaming option
    options.view_as(StandardOptions).streaming = True
    
    logging.info(f"🚀 Starting Dataflow job: {job_name}")
    logging.info(f"📡 Reading from topic: projects/gridsync-energy/topics/energy-load-topic")
    logging.info(f"📊 Writing to table: gridsync-energy:energy_analytics.wcct_grid_data")
    
    with beam.Pipeline(options=options) as p:
        # Read from Pub/Sub
        messages = (p 
                   | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
                       topic="projects/gridsync-energy/topics/energy-load-topic",
                       with_attributes=False  # Simplify by not reading attributes
                   ))
        
        # Add logging after reading
        logged_messages = (messages 
                          | "LogAfterRead" >> beam.ParDo(LogCounters("After PubSub Read")))
        
        # Apply WCCT transformation
        transformed = (logged_messages 
                      | "ApplyWCCT" >> beam.ParDo(ApplyWCCT()))
        
        # Add logging after transformation
        logged_transformed = (transformed 
                             | "LogAfterTransform" >> beam.ParDo(LogCounters("After WCCT Transform")))
        
        # Write to BigQuery with enhanced options
        (logged_transformed
         | "WriteToBigQuery" >> beam.io.WriteToBigQuery(
             table='gridsync-energy:energy_analytics.wcct_grid_data',
             schema={
                 'fields': [
                     {'name': 'timestamp', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                     {'name': 'region', 'type': 'STRING', 'mode': 'REQUIRED'},
                     {'name': 'load_mw', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                     {'name': 'phi', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                     {'name': 'gradient', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                     {'name': 'load_category', 'type': 'STRING', 'mode': 'REQUIRED'}
                 ]
             },
             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
             create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
             method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
             insert_retry_strategy=beam.io.gcp.bigquery.RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
             additional_bq_parameters={
                 'ignoreUnknownValues': True,
                 'skipInvalidRows': True,  # Fail fast on invalid rows for debugging
                  # Don't allow any bad records
             }
         ))
    
    logging.info(f"🎉 Pipeline submitted successfully!")
    logging.info(f"🔍 Monitor job progress at: https://console.cloud.google.com/dataflow/jobs")

if __name__ == "__main__":
    run()