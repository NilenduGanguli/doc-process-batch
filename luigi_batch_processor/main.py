"""
Main entry point for the Luigi Batch Processor
"""
import os
import sys
import logging
import luigi
from luigi_batch_processor.tasks import BatchProcessorWorkflow, BatchFetchWorkflow
from luigi_batch_processor.config import LoggingConfig

# Setup logging
LoggingConfig.setup_logging()
logger = logging.getLogger(__name__)

def run_batch_processor(batch_size: int = 10, dynamic_scheduling: bool = True):
    """
    Run the main batch processor workflow
    
    Args:
        batch_size: Number of records to process in each batch
        dynamic_scheduling: Whether to use dynamic scheduling or fixed intervals
    """
    logger.info("Starting Batch Processor Workflow")
    logger.info(f"Batch size: {batch_size}, Dynamic scheduling: {dynamic_scheduling}")
    
    success = luigi.build(
        [BatchProcessorWorkflow(
            batch_size=batch_size,
            dynamic_scheduling=dynamic_scheduling
        )],
        local_scheduler=False,
        detailed_summary=True,
        log_level='INFO'
    )
    
    if success:
        logger.info("Batch Processor Workflow completed successfully")
    else:
        logger.error("Batch Processor Workflow failed")
        sys.exit(1)

def run_batch_fetch_workflow():
    """
    Run the batch fetch workflow to process waiting batches
    """
    logger.info("Starting Batch Fetch Workflow")
    
    success = luigi.build(
        [BatchFetchWorkflow()],
        local_scheduler=False,
        detailed_summary=True,
        log_level='INFO'
    )
    
    if success:
        logger.info("Batch Fetch Workflow completed successfully")
    else:
        logger.error("Batch Fetch Workflow failed")
        sys.exit(1)

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Luigi Batch Processor")
    parser.add_argument("--workflow", choices=["push", "fetch"], required=True,
                       help="Workflow to run: 'push' for data processing, 'fetch' for result retrieval")
    parser.add_argument("--batch-size", type=int, default=10,
                       help="Number of records to process (for push workflow)")
    parser.add_argument("--dynamic-scheduling", action="store_true", default=True,
                       help="Use dynamic scheduling based on API estimated delay")
    parser.add_argument("--fixed-intervals", action="store_true",
                       help="Use fixed 10-minute intervals instead of dynamic scheduling")
    
    args = parser.parse_args()
    
    # Handle scheduling mode
    dynamic_scheduling = not args.fixed_intervals
    
    try:
        if args.workflow == "push":
            run_batch_processor(
                batch_size=args.batch_size,
                dynamic_scheduling=dynamic_scheduling
            )
        elif args.workflow == "fetch":
            run_batch_fetch_workflow()
    except KeyboardInterrupt:
        logger.info("Process interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        sys.exit(1)