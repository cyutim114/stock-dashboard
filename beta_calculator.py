"""
計算股票 Beta 係數的模組（採用 CAPM 超額報酬回歸模型）

理論模型（CAPM，資本資產定價模型）：
    E(r_i) = r_f + β_i * [E(r_m) - r_f]

實證估計（將 CAPM 移項為超額報酬迴歸式）：
    r_{i,t} - r_{f,t} = α_i + β_i * (r_{m,t} - r_{f,t}) + ε_{i,t}

最小平方法（OLS）估計式：
    β_i = Cov(r_i - r_f, r_m - r_f) / Var(r_m - r_f)
"""

import numpy as np
import pandas as pd
import yfinance as yf
from typing import Dict, List, Tuple, Optional
from datetime import datetime, timedelta


# 台股年化無風險利率預設值（參考台灣銀行一年期定存利率 / 台灣公債殖利率約 1.70%）
DEFAULT_TW_RISK_FREE_RATE = 0.017
TRADING_DAYS_PER_YEAR = 252


class BetaCalculator:
    """依據 CAPM 超額報酬迴歸模型計算個股 Beta 係數與預期報酬率"""

    def __init__(
        self,
        market_index: str = "^TWII",
        period: str = "1y",
        risk_free_rate: float = DEFAULT_TW_RISK_FREE_RATE
    ):
        """
        初始化 CAPM Beta 計算器

        Args:
            market_index: 市場指數代號，預設為台灣加權指數 ^TWII
            period: 計算期間，預設為 1 年 ("1y")
            risk_free_rate: 年化無風險利率 r_f（預設 0.017，即 1.70%）
        """
        self.market_index = market_index
        self.period = period
        self.risk_free_rate = float(risk_free_rate)
        # 將年化無風險利率複利換算為日無風險利率：r_{f,daily} = (1 + r_f)^(1/252) - 1
        self.daily_rf = (1.0 + self.risk_free_rate) ** (1.0 / TRADING_DAYS_PER_YEAR) - 1.0
        self.market_data = None
        self.market_returns = None
        self.market_excess_returns = None
        self.load_market_data()

    def load_market_data(self):
        """載入市場指數數據並計算市場日報酬率 r_m 與市場風險溢酬 (r_m - r_f)"""
        try:
            index_data = yf.download(
                self.market_index,
                period=self.period,
                progress=False
            )
            if index_data.empty:
                raise ValueError(f"無法獲取 {self.market_index} 的數據")

            # 存儲原始數據用於對齊
            self.market_data = index_data

            # 處理不同的數據格式（含 yfinance MultiIndex 相容）
            if isinstance(index_data, pd.DataFrame):
                if 'Adj Close' in index_data.columns:
                    close_prices = index_data['Adj Close']
                elif 'Close' in index_data.columns:
                    close_prices = index_data['Close']
                else:
                    raise ValueError(f"無法找到價格列，可用列: {list(index_data.columns)}")
                if isinstance(close_prices, pd.DataFrame):
                    close_prices = close_prices.iloc[:, 0]
            else:
                close_prices = index_data

            # 計算市場日報酬率 r_m 與市場超額報酬（市場風險溢酬）(r_m - r_f)
            self.market_returns = close_prices.pct_change().dropna()
            self.market_excess_returns = self.market_returns - self.daily_rf
        except Exception as e:
            print(f"載入市場數據失敗: {e}")
            self.market_returns = None
            self.market_excess_returns = None

    @staticmethod
    def _estimate_capm_beta(stock_excess: np.ndarray, market_excess: np.ndarray) -> Optional[float]:
        """
        以 CAPM 超額報酬迴歸式估計 β_i：
            r_{i,t} - r_f = α_i + β_i * (r_{m,t} - r_f) + ε_{i,t}
            β_i = Cov(r_i - r_f, r_m - r_f) / Var(r_m - r_f)
        """
        if len(stock_excess) < 30 or len(market_excess) < 30:
            return None

        cov_matrix = np.cov(stock_excess, market_excess, ddof=1)
        var_market_excess = cov_matrix[1, 1]
        if var_market_excess == 0 or np.isnan(var_market_excess):
            return None

        beta = cov_matrix[0, 1] / var_market_excess
        return float(beta) if not np.isnan(beta) else None

    def calculate_capm_expected_return(self, beta: float) -> Optional[float]:
        """
        依 CAPM 公式計算資產 i 的年化預期報酬率：
            E(r_i) = r_f + β_i * [E(r_m) - r_f]
        """
        if beta is None or self.market_returns is None or len(self.market_returns) < 30:
            return None
        annual_market_return = float(self.market_returns.mean()) * TRADING_DAYS_PER_YEAR
        market_risk_premium = annual_market_return - self.risk_free_rate
        expected_return = self.risk_free_rate + beta * market_risk_premium
        return float(expected_return)

    def calculate_beta_from_series(self, close_prices: pd.Series) -> Optional[float]:
        """
        直接使用已知的個股收盤價時間序列（例如本地 PostgreSQL DailyPrice）計算 CAPM 超額報酬 Beta，
        免去重複呼叫 yfinance 下載，將耗時壓縮至 < 2ms。
        """
        if self.market_excess_returns is None or len(self.market_excess_returns) < 30:
            return None
        if close_prices is None or len(close_prices) < 35:
            return None
        try:
            s = close_prices.dropna().sort_index()
            if len(s) < 35:
                return None
            # 統一移除時區並以日期對齊（避免 tz-aware 與 tz-naive 交集為空）
            s_idx = pd.to_datetime(s.index).tz_localize(None).normalize()
            s = pd.Series(s.values, index=s_idx)
            s = s[~s.index.duplicated(keep='last')]

            m_idx = pd.to_datetime(self.market_excess_returns.index).tz_localize(None).normalize()
            m_excess = pd.Series(self.market_excess_returns.values, index=m_idx)
            m_excess = m_excess[~m_excess.index.duplicated(keep='last')]

            stock_returns = s.pct_change().dropna()
            stock_excess_returns = stock_returns - self.daily_rf

            common_dates = m_excess.index.intersection(stock_excess_returns.index)
            if len(common_dates) < 30:
                return None

            m_arr = np.asarray(m_excess.reindex(common_dates), dtype=float).flatten()
            s_arr = np.asarray(stock_excess_returns.reindex(common_dates), dtype=float).flatten()
            mask = ~(np.isnan(m_arr) | np.isnan(s_arr))
            return self._estimate_capm_beta(s_arr[mask], m_arr[mask])
        except Exception as e:
            print(f"本地序列計算 CAPM Beta 失敗: {e}")
            return None

    def calculate_beta(self, stock_code: str) -> Optional[float]:
        """
        使用 CAPM 超額報酬迴歸計算單支股票的 Beta 係數

        Formula:
            r_{i,t} - r_f = α_i + β_i * (r_{m,t} - r_f) + ε_{i,t}
            β_i = Cov(r_i - r_f, r_m - r_f) / Var(r_m - r_f)

        Args:
            stock_code: 股票代號（yfinance 格式，例如 "2330.TW"）

        Returns:
            Beta 係數，如果計算失敗則返回 None
        """
        if self.market_excess_returns is None or len(self.market_excess_returns) < 30:
            return None

        try:
            # 下載股票數據
            stock_data = yf.download(
                stock_code,
                period=self.period,
                progress=False
            )

            if stock_data.empty:
                return None

            # 處理不同的數據格式
            if isinstance(stock_data, pd.DataFrame):
                if 'Adj Close' in stock_data.columns:
                    close_prices = stock_data['Adj Close']
                elif 'Close' in stock_data.columns:
                    close_prices = stock_data['Close']
                else:
                    return None
                if isinstance(close_prices, pd.DataFrame):
                    close_prices = close_prices.iloc[:, 0]
            else:
                close_prices = stock_data

            # 計算個股日報酬率 r_i 與個股超額報酬 (r_i - r_f)
            stock_returns = close_prices.pct_change().dropna()
            stock_excess_returns = stock_returns - self.daily_rf

            # 對齊交易日時間序列
            common_dates = self.market_excess_returns.index.intersection(stock_excess_returns.index)
            if len(common_dates) < 30:
                return None

            market_excess = self.market_excess_returns.reindex(common_dates)
            stock_excess = stock_excess_returns.reindex(common_dates)

            # 轉換為 NumPy 陣列並移除任何 NaN
            m_arr = np.asarray(market_excess, dtype=float).flatten()
            s_arr = np.asarray(stock_excess, dtype=float).flatten()
            mask = ~(np.isnan(m_arr) | np.isnan(s_arr))
            m_arr = m_arr[mask]
            s_arr = s_arr[mask]

            # 依 CAPM 超額報酬迴歸計算 β_i
            return self._estimate_capm_beta(s_arr, m_arr)

        except Exception as e:
            print(f"計算 {stock_code} 的 CAPM Beta 失敗: {e}")
            return None

    def calculate_batch_beta_and_prices(self, stock_codes: List[str]) -> Tuple[Dict[str, Optional[float]], Dict[str, Optional[float]]]:
        """
        批量計算多支股票的 CAPM 超額報酬 Beta 係數與最新價格 (優化版)

        Formula:
            r_{i,t} - r_f = α_i + β_i * (r_{m,t} - r_f) + ε_{i,t}
            β_i = Cov(r_i - r_f, r_m - r_f) / Var(r_m - r_f)

        Args:
            stock_codes: 股票代號列表 (yfinance 格式，例如 "2330.TW")

        Returns:
            Tuple[betas_dict, prices_dict]
        """
        betas = {}
        prices = {}

        if self.market_excess_returns is None or len(self.market_excess_returns) < 30:
            return {code: None for code in stock_codes}, {code: None for code in stock_codes}

        try:
            # 一次性下載所有股票的歷史數據
            stock_data = yf.download(
                stock_codes,
                period=self.period,
                progress=False,
                group_by='ticker'
            )

            if stock_data.empty:
                return {code: None for code in stock_codes}, {code: None for code in stock_codes}

            for code in stock_codes:
                try:
                    # 獲取該股票的數據
                    if len(stock_codes) == 1:
                        ticker_df = stock_data
                    else:
                        if code in stock_data.columns.levels[0]:
                            ticker_df = stock_data[code]
                        else:
                            betas[code] = None
                            prices[code] = None
                            continue

                    # 提取價格列
                    close_col = 'Adj Close' if 'Adj Close' in ticker_df.columns else 'Close'
                    prices_series = ticker_df[close_col]
                    if isinstance(prices_series, pd.DataFrame):
                        prices_series = prices_series.iloc[:, 0]
                    prices_series = prices_series.dropna()

                    # 獲取最新價格
                    if not prices_series.empty:
                        prices[code] = float(prices_series.iloc[-1])
                    else:
                        prices[code] = None

                    # 計算個股日報酬率 r_i 與個股超額報酬 (r_i - r_f)
                    stock_returns = prices_series.pct_change().dropna()
                    stock_excess_returns = stock_returns - self.daily_rf

                    # 對齊交易日時間序列
                    common_dates = self.market_excess_returns.index.intersection(stock_excess_returns.index)
                    if len(common_dates) < 30:
                        betas[code] = None
                        continue

                    market_excess = self.market_excess_returns.reindex(common_dates)
                    stock_excess = stock_excess_returns.reindex(common_dates)

                    m_arr = np.asarray(market_excess, dtype=float).flatten()
                    s_arr = np.asarray(stock_excess, dtype=float).flatten()

                    mask = ~(np.isnan(m_arr) | np.isnan(s_arr))
                    m_arr = m_arr[mask]
                    s_arr = s_arr[mask]

                    # 依 CAPM 超額報酬迴歸估計 β_i
                    betas[code] = self._estimate_capm_beta(s_arr, m_arr)
                except Exception as e:
                    print(f"計算 {code} CAPM Beta 失敗: {e}")
                    betas[code] = None
                    prices[code] = None
        except Exception as e:
            print(f"批量下載數據失敗: {e}")
            for code in stock_codes:
                betas[code] = None
                prices[code] = None

        return betas, prices

    def calculate_batch_beta(self, stock_codes: List[str]) -> Dict[str, Optional[float]]:
        """
        批量計算多支股票的Beta係數 (已優化為單次下載)
        
        Args:
            stock_codes: 股票代號列表
        
        Returns:
            {股票代號: Beta係數} 的字典
        """
        betas, _ = self.calculate_batch_beta_and_prices(stock_codes)
        return betas

    def classify_stocks(
        self,
        stock_betas: Dict[str, Optional[float]],
        tolerance: float = 0.001
    ) -> Dict[str, List[str]]:
        """
        根據Beta係數分類股票
        
        Args:
            stock_betas: {股票代號: Beta係數} 的字典
            tolerance: 對於Beta=1的容差（預設±0.001，僅包含0.999-1.001）
        
        Returns:
            {分類: [股票代號列表]} 的字典
        """
        conservative = []  # Beta < 1（低波動 / 保守型，含 Beta < 0）
        balanced = []      # Beta ≈ 1（穩健型）
        aggressive = []    # Beta > 1（積極型）

        for code, beta in stock_betas.items():
            if beta is None:
                continue
            
            if beta < 1:
                conservative.append((code, beta))
            elif abs(beta - 1) <= tolerance:
                balanced.append((code, beta))
            else:
                aggressive.append((code, beta))

        # 按Beta值排序
        conservative.sort(key=lambda x: x[1])
        balanced.sort(key=lambda x: x[1])
        aggressive.sort(key=lambda x: x[1], reverse=True)

        return {
            "conservative": [
                {"code": code, "beta": round(beta, 3)} 
                for code, beta in conservative
            ],
            "balanced": [
                {"code": code, "beta": round(beta, 3)} 
                for code, beta in balanced
            ],
            "aggressive": [
                {"code": code, "beta": round(beta, 3)} 
                for code, beta in aggressive
            ]
        }


def get_recommended_stocks(
    risk_profile: str,
    stock_list: List[str],
    count: int = 5
) -> List[Dict]:
    """
    根據風險屬性推薦股票
    
    Args:
        risk_profile: 風險屬性 ("保守型", "穩健型", "積極型")
        stock_list: 股票代號列表
        count: 推薦數量
    
    Returns:
        推薦股票列表
    """
    calculator = BetaCalculator()
    
    # 轉換股票代號格式
    tw_stocks = [f"{code}.TW" for code in stock_list]
    
    # 計算所有股票的Beta
    betas = calculator.calculate_batch_beta(tw_stocks)
    
    # 分類股票
    classified = calculator.classify_stocks(betas)
    
    # 根據風險屬性推薦
    if risk_profile == "保守型":
        recommendations = classified["conservative"]
    elif risk_profile == "穩健型":
        recommendations = classified["balanced"]
    else:  # 積極型
        recommendations = classified["aggressive"]
    
    return recommendations[:count]
