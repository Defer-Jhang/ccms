"""Message name mappings used by BALPS message summaries."""


MESSAGE_TITLE_MAPPING = {
    "AlarmStopReport": "W1001_Alarm_Report",
    "StoreHouseStatusRequest": "W2002_Status_Req",
    "StoreHouseStatusReply": "W2002_Status_Rsp",
    "StoreHouseStepCheckRequest": "W2003_StepCheck_Req",
    "StoreHouseStepCheckReply": "W2003_StepCheck_Rsp",
    "StoreHouseNGCheckRequest": "W2004_NGCheck_Req",
    "StoreHouseNGCheckReply": "W2004_NGCheck_Rsp",
    "JudgmentCompletionNotificationRequest": "W2005_Stop_Req",
    "JudgmentCompletionNotificationReply": "W2005_Stop_Rsp",
    "AliveRequest": "W0002_Alive_Req",
    "AliveReply": "W0002_Alive_Rsp",
    "SyncTimeRequest": "W0001_SyncTime_Req",
    "SyncTimeReply": "W0001_SyncTime_Rsp",
}


def get_message_title(message_name):
    """Return the mapped title, or the original name when unmapped."""
    return MESSAGE_TITLE_MAPPING.get(message_name, message_name)
