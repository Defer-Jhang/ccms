import threading
import os
import sys
import json
from zipfile import Path

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from balps import task_mgr
from balps import message_mgr
from balps.log_mgr import logging_api

if __name__ == "__main__":
    logger = None
    logging = None
    try:
        logger = logging_api(filename=os.path.join("logs", f"{os.path.splitext(os.path.basename(sys.argv[0]))[0]}"), backup_count=7)
        logging = logger.get_logger()
        # Load Input Config
        with open("core\\main\\config.json") as json_file:
            config_data = json.load(json_file)
        with open("core\\fc\\FlowControl.json") as flow_config_file:
            flow_config_data = json.load(flow_config_file)

        # Create Task Manager Thread
        task_manager_obj = task_mgr.TaskManager(
            config_data["ccms_ip"],
            force_replace_duplicate_task=flow_config_data["meas"][0]["variable"].get(
                "w2002_force_replace_duplicate_task",
                False,
            ),
        )
        task_thread = threading.Thread(target=task_manager_obj.schedule_tasks)
        # Create Message Manager Thread
        msg_manager_obj = message_mgr.MessageManager(config_data["ccs_ip"], config_data["ccs_port"], task_manager_obj)
        message_thread = threading.Thread(target=msg_manager_obj.run)
        # task_operation_thread = threading.Thread(target=msg_manager_obj.handle_task_operation, daemon=True)
        # task_operation_thread.start()

        task_thread.start() #schedule_tasks
        message_thread.start()
        task_thread.join() #schedule_tasks
        message_thread.join()
        # task_operation_thread.join()
    except Exception:
        if logging is not None:
            try:
                details = (
                    logger.get_slim_error_log()
                    if logger is not None
                    else "CCMS logger was not initialized"
                )
                logging.error(f"CCMS start failed\n{details}")
            except Exception:
                # Preserve the original failure if logging itself is broken.
                pass
        raise
