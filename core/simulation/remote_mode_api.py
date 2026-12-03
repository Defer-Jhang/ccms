import logging
import time
import Pyro5.api
import Pyro5.errors

# 設置日誌輸出
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("RemoteClient")

# 常量定義（對應 server 端的儀器常數）
P2_CEB = "P2_CEB"
P2_PWR = "P2_PWR"


class RemoteModeClient:
    """遠端控制 RemoteModeAPI 的客戶端封裝"""

    def __init__(self, host="127.0.0.1", port=9090, object_id="RemoteModeAPI", nameserver=False):
        """
        初始化客戶端連接
        :param host: 遠端 Server IP
        :param port: 遠端 Server 端口 (若使用 nameserver 則為 NS 端口)
        :param object_id: Pyro 註冊的物件 ID (預設通常為 class 名稱)
        :param nameserver: 是否透過 Pyro Name Server 解析
        """
        if host.startswith(("PYRO:", "PYRONAME:")):
            uri = host
        elif nameserver:
            # 透過 Name Server 尋找對象
            uri = f"PYRONAME:{object_id}@{host}:{port}"
        else:
            # 直接指定目標主機與端口
            uri = f"PYRO:{object_id}@{host}:{port}"

        logger.info(f"Connecting to Pyro server: {uri}")
        self._proxy = Pyro5.api.Proxy(uri)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        """釋放 Proxy 連線"""
        if self._proxy is not None:
            self._proxy._pyroRelease()
            logger.info("Proxy connection released.")

    # ---------------- 基礎連線與儀器狀態 ----------------

    def connect(self) -> dict:
        """連線所有底層儀器 (包含 P1 與 P2 設備)"""
        try:
            return self._proxy.connect()
        except Pyro5.errors.CommunicationError as e:
            logger.error(f"連線失敗: {e}")
            raise

    def disconnect(self, instrument_name: str) -> bool:
        """斷開指定儀器 (如: P2_CEB, P2_PWR)"""
        return self._proxy.disconnect(instrument_name)

    def is_connected(self, instrument_name: str) -> bool:
        """查詢指定儀器是否連線"""
        return self._proxy.is_connected(instrument_name)

    def get_mode(self, profile="P1"):
        """獲取目前運作模式 (profile: 'P1' 或 'P2')"""
        return self._proxy.get_mode(profile)

    def get_wire_pwr_status(self):
        """獲取線材電源狀態"""
        return self._proxy.get_wire_pwr_status()

    def reload_settings(self, path="SettingConfigure.xml") -> bool:
        """重新載入設定檔"""
        return self._proxy.reload_settings(path)

    def trigger_wire_owvp(self, timer: float = 0):
        """觸發過壓保護測試 (Oneway 非阻塞呼叫)"""
        logger.info(f"觸發 Wire OWVP, timer={timer}")
        self._proxy.trigger_wire_owvp(timer)

    # ---------------- P1 模式流程 ----------------

    def p1_battery_entry(self) -> bool:
        """P1 電池接入 (同步回傳)"""
        logger.info("執行 P1 電池接入...")
        return self._proxy.P1_mode_battery_entry()

    def p1_cc_charge(self, timer: float = 0):
        """
        P1 定電流充電 (伺服端為 @Pyro5.api.oneway，發送後立即返回)
        :param timer: 執行時間 (秒)，傳入 0 則使用預設配置時間
        """
        logger.info(f"觸發 P1 CC 充電 (timer={timer}s)...")
        self._proxy.P1_mode_cc_charge(timer)

    def p1_idle(self, timer: float = 0):
        """P1 靜置模式 (Oneway 呼叫)"""
        logger.info(f"觸發 P1 靜置 (timer={timer}s)...")
        self._proxy.P1_mode_idle(timer)

    def p1_battery_exit(self) -> bool:
        """P1 退出電池 (同步回傳)"""
        logger.info("執行 P1 電池退出...")
        return self._proxy.P1_mode_battery_exit()

    # ---------------- P2 模式流程 ----------------

    def p2_battery_entry(self) -> bool:
        """P2 電池接入 (開啟線路電源與 CEB 電池組)"""
        logger.info("執行 P2 電池接入...")
        return self._proxy.P2_mode_battery_entry()

    def p2_cc_charge(self, timer: float = 0):
        """P2 定電流充電 (Oneway 呼叫)"""
        logger.info(f"觸發 P2 CC 充電 (timer={timer}s)...")
        self._proxy.P2_mode_cc_charge(timer)

    def p2_idle(self, timer: float = 0):
        """P2 靜置模式 (Oneway 呼叫)"""
        logger.info(f"觸發 P2 靜置 (timer={timer}s)...")
        self._proxy.P2_mode_idle(timer)

    def p2_battery_exit(self) -> bool:
        """P2 退出電池 (關閉 OWON 與 CEB，並關閉線路電源)"""
        logger.info("執行 P2 電池退出...")
        return self._proxy.P2_mode_battery_exit()


# ---------------- 使用範例 ----------------
if __name__ == "__main__":
    # 請替換為遠端測試機台的實際 IP 與 Daemon 監聽的 Port
    SERVER_IP = "192.168.1.100"
    SERVER_PORT = 9090

    # 使用 context manager 自動管理連線生命週期
    with RemoteModeClient(host=SERVER_IP, port=SERVER_PORT) as client:
        try:
            # 1. 初始化並連線所有儀器
            status = client.connect()
            logger.info(f"儀器連線狀態: {status}")

            # 2. 檢查關鍵硬體連線
            if not client.is_connected(P2_PWR) or not client.is_connected(P2_CEB):
                logger.warning("P2 相關設備尚未完全就緒！")

            # 3. 執行 P2 測試流程示範
            logger.info("--- 開始執行 P2 測試流程 ---")
            
            # Step 1: 電池接入
            ok = client.p2_battery_entry()
            if not ok:
                raise RuntimeError("P2 Battery Entry 失敗")
            
            logger.info(f"目前 P2 模式狀態碼: {client.get_mode('P2')}")

            # Step 2: 定電流充電 5 秒
            # 注意: P2_mode_cc_charge 是 oneway 方法，函式呼叫會瞬間返回，
            # 若需要等待執行完畢，需在客戶端手動 sleep 或輪詢狀態。
            charge_time = 5
            client.p2_cc_charge(timer=charge_time)
            time.sleep(charge_time + 1)  # 等待斜率升壓完成

            # Step 3: 靜置 3 秒
            idle_time = 3
            client.p2_idle(timer=idle_time)
            time.sleep(idle_time + 1)

            # Step 4: 測試完畢退出
            exit_ok = client.p2_battery_exit()
            logger.info(f"P2 Battery Exit 結果: {exit_ok}")

        except Pyro5.errors.CommunicationError as err:
            logger.error(f"RPC 通訊異常: {err}")
        except Exception as e:
            logger.error(f"流程執行中斷: {e}")
