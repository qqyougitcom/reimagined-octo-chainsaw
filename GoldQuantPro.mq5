//+------------------------------------------------------------------+
//|                                              GoldQuantPro.mq5    |
//|                    先进外汇黄金(XAUUSD)量化交易EA                  |
//|                  多策略融合 · 动态风控 · ATR自适应止损             |
//+------------------------------------------------------------------+
#property copyright "GoldQuantPro"
#property link      ""
#property version   "1.00"
#property strict
#property description "多策略融合的黄金量化EA:趋势+动量+ATR风控+资金管理"

#include <Trade\Trade.mqh>
#include <Trade\PositionInfo.mqh>
#include <Trade\SymbolInfo.mqh>

//==================== 输入参数 ====================
input group "===== 交易设置 ====="
input double   InpLotSize          = 0.01;       // 固定手数(RiskPercent=0时使用)
input double   InpRiskPercent      = 1.0;        // 单笔风险比例%(0=固定手数)
input int      InpMaxPositions     = 3;          // 最大同时持仓数
input int      InpMagicNumber      = 20240719;   // 魔术码(识别本EA订单)

input group "===== 趋势策略 ====="
input int      InpFastEMA          = 21;         // 快EMA周期
input int      InpSlowEMA          = 55;         // 慢EMA周期
input int      InpTrendEMA         = 200;        // 趋势EMA周期
input ENUM_TIMEFRAMES InpTrendTF   = PERIOD_H4;  // 趋势判断周期(大周期)
input double   InpADXThreshold     = 22.0;       // ADX趋势强度阈值

input group "===== 动量策略 ====="
input int      InpRSIPeriod        = 14;         // RSI周期
input double   InpRSIOverbought    = 70.0;       // RSI超买
input double   InpRSIOversold      = 30.0;       // RSI超卖
input int      InpMACDFast         = 12;         // MACD快线
input int      InpMACDSlow         = 26;         // MACD慢线
input int      InpMACDSignal       = 9;          // MACD信号线

input group "===== 止损止盈(ATR倍数) ====="
input int      InpATRPeriod        = 14;         // ATR周期
input double   InpSLMultiplier     = 1.8;        // 止损ATR倍数
input double   InpTPMultiplier     = 3.6;        // 止盈ATR倍数(盈亏比2:1)
input double   InpBreakEvenAt      = 1.0;        // 盈利多少ATR后移止损到保本
input double   InpTrailingStart    = 1.5;        // 移动止损启动ATR倍数
input double   InpTrailingStep     = 0.3;        // 移动止损步长ATR倍数
input double   InpPartialClosePct  = 50.0;       // 触发保本时部分平仓比例%

input group "===== 过滤器 ====="
input int      InpMaxSpread        = 50;         // 最大点差(点,0=不限制)
input int      InpStartHour        = 1;          // 交易开始小时(服务器时间)
input int      InpEndHour          = 22;         // 交易结束小时
input bool     InpCloseOnFriday    = true;       // 周五定时平仓
input int      InpFridayCloseHour  = 20;         // 周五平仓小时
input int      InpMinBarsBetween   = 5;          // 两次开仓最少K线间隔

input group "===== 资金管理 ====="
input double   InpMaxDailyLossPct  = 5.0;        // 单日最大亏损%触发停止
input double   InpMaxDrawdownPct   = 15.0;       // 最大回撤%触发停止
input bool     InpUseMoneyMgmt     = true;       // 启用资金管理(按风险计算手数)

//==================== 全局对象 ====================
CTrade         trade;
CPositionInfo  posInfo;
CSymbolInfo    symInfo;

// 指标句柄
int            hFastEMA = INVALID_HANDLE;
int            hSlowEMA = INVALID_HANDLE;
int            hTrendEMA = INVALID_HANDLE;
int            hADX = INVALID_HANDLE;
int            hRSI = INVALID_HANDLE;
int            hMACD = INVALID_HANDLE;
int            hATR = INVALID_HANDLE;

// 状态变量
double         g_dayStartEquity = 0;
double         g_peakEquity = 0;
datetime       g_currentDay = 0;
datetime       g_lastOrderBar = 0;
bool           g_tradingHalted = false;

//+------------------------------------------------------------------+
//| 初始化                                                            |
//+------------------------------------------------------------------+
int OnInit()
{
   if(!symInfo.Name(_Symbol)) {
      Print("错误: 无法获取品种信息 ", _Symbol);
      return INIT_FAILED;
   }
   symInfo.RefreshRates();

   trade.SetExpertMagicNumber(InpMagicNumber);
   trade.SetMarginMode();
   trade.SetTypeFillingBySymbol(_Symbol);
   trade.SetDeviationInPoints(20);

   // 创建指标句柄
   hFastEMA  = iMA(_Symbol, _Period, InpFastEMA, 0, MODE_EMA, PRICE_CLOSE);
   hSlowEMA  = iMA(_Symbol, _Period, InpSlowEMA, 0, MODE_EMA, PRICE_CLOSE);
   hTrendEMA = iMA(_Symbol, InpTrendTF, InpTrendEMA, 0, MODE_EMA, PRICE_CLOSE);
   hADX      = iADX(_Symbol, _Period, 14);
   hRSI      = iRSI(_Symbol, _Period, InpRSIPeriod, PRICE_CLOSE);
   hMACD     = iMACD(_Symbol, _Period, InpMACDFast, InpMACDSlow, InpMACDSignal, PRICE_CLOSE);
   hATR      = iATR(_Symbol, _Period, InpATRPeriod);

   if(hFastEMA==INVALID_HANDLE || hSlowEMA==INVALID_HANDLE ||
      hTrendEMA==INVALID_HANDLE || hADX==INVALID_HANDLE ||
      hRSI==INVALID_HANDLE || hMACD==INVALID_HANDLE ||
      hATR==INVALID_HANDLE) {
      Print("错误: 指标句柄创建失败");
      return INIT_FAILED;
   }

   g_dayStartEquity = AccountInfoDouble(ACCOUNT_EQUITY);
   g_peakEquity     = g_dayStartEquity;
   g_currentDay     = TimeCurrent();
   g_tradingHalted  = false;

   Print("GoldQuantPro 初始化成功 | 品种=", _Symbol,
         " | 周期=", EnumToString(_Period),
         " | 风险=", DoubleToString(InpRiskPercent,2),"%");
   return INIT_SUCCEEDED;
}

//+------------------------------------------------------------------+
//| 反初始化                                                          |
//+------------------------------------------------------------------+
void OnDeinit(const int reason)
{
   if(hFastEMA  != INVALID_HANDLE) IndicatorRelease(hFastEMA);
   if(hSlowEMA  != INVALID_HANDLE) IndicatorRelease(hSlowEMA);
   if(hTrendEMA != INVALID_HANDLE) IndicatorRelease(hTrendEMA);
   if(hADX      != INVALID_HANDLE) IndicatorRelease(hADX);
   if(hRSI      != INVALID_HANDLE) IndicatorRelease(hRSI);
   if(hMACD     != INVALID_HANDLE) IndicatorRelease(hMACD);
   if(hATR      != INVALID_HANDLE) IndicatorRelease(hATR);
}

//+------------------------------------------------------------------+
//| Tick事件                                                          |
//+------------------------------------------------------------------+
void OnTick()
{
   if(!symInfo.RefreshRates()) return;

   CheckNewDay();

   // 资金管理 / 风控检查
   if(!CheckRiskLimits()) {
      // 触发风控,仅管理不平新仓
      ManagePositions();
      return;
   }

   // 管理已有持仓(保本/移动止损/部分平仓)
   ManagePositions();

   // 限制:最大持仓、交易时间、点差、最小间隔
   if(CountPositions() >= InpMaxPositions) return;
   if(!IsTradingTime()) return;
   if(!CheckSpread()) return;
   if(!CheckBarInterval()) return;

   int signal = GetSignal();
   if(signal == 1)       OpenTrade(ORDER_TYPE_BUY);
   else if(signal == -1) OpenTrade(ORDER_TYPE_SELL);
}

//+------------------------------------------------------------------+
//| 综合信号:趋势(大周期EMA)+动量(RSI+MACD)+强度(ADX)             |
//| 返回: 1=买  -1=卖  0=无信号                                       |
//+------------------------------------------------------------------+
int GetSignal()
{
   double fastEMA[2], slowEMA[2], trendEMA[2];
   double adx[1], rsi[2];
   double macdMain[2], macdSig[2];

   if(CopyBuffer(hFastEMA,  0, 0, 2, fastEMA)   < 2) return 0;
   if(CopyBuffer(hSlowEMA,  0, 0, 2, slowEMA)   < 2) return 0;
   if(CopyBuffer(hTrendEMA, 0, 0, 2, trendEMA)  < 2) return 0;
   if(CopyBuffer(hADX,      0, 0, 1, adx)       < 1) return 0;
   if(CopyBuffer(hRSI,      0, 0, 2, rsi)       < 2) return 0;
   if(CopyBuffer(hMACD,     0, 0, 2, macdMain)  < 2) return 0;
   if(CopyBuffer(hMACD,     1, 0, 2, macdSig)   < 2) return 0;

   ArraySetAsSeries(fastEMA, true);
   ArraySetAsSeries(slowEMA, true);
   ArraySetAsSeries(trendEMA, true);
   ArraySetAsSeries(rsi, true);
   ArraySetAsSeries(macdMain, true);
   ArraySetAsSeries(macdSig, true);

   double price = symInfo.Ask();

   // 1)趋势过滤:价格必须在趋势EMA正确一侧(大周期方向)
   bool trendUp   = price > trendEMA[0];
   bool trendDown = price < trendEMA[0];

   // 2)趋势强度过滤
   if(adx[0] < InpADXThreshold) return 0;

   // 3)均线方向
   bool emaUp   = fastEMA[0] > slowEMA[0];
   bool emaDown = fastEMA[0] < slowEMA[0];

   // 4)动量确认(RSI非超买/超卖 + MACD方向一致)
   bool macdUp   = macdMain[0] > macdSig[0];
   bool macdDown = macdMain[0] < macdSig[0];

   // 买入:趋势向上+均线多头+MACD多头+RSI未超买
   if(trendUp && emaUp && macdUp &&
      rsi[0] < InpRSIOverbought && rsi[0] > 45.0 &&
      rsi[0] >= rsi[1]) {
      return 1;
   }

   // 卖出:趋势向下+均线空头+MACD空头+RSI未超卖
   if(trendDown && emaDown && macdDown &&
      rsi[0] > InpRSIOversold && rsi[0] < 55.0 &&
      rsi[0] <= rsi[1]) {
      return -1;
   }

   return 0;
}

//+------------------------------------------------------------------+
//| 计算手数:按风险比例或固定手数                                      |
//+------------------------------------------------------------------+
double CalculateLotSize(double slDistance)
{
   if(!InpUseMoneyMgmt || InpRiskPercent <= 0)
      return NormalizeLot(InpLotSize);

   double balance   = AccountInfoDouble(ACCOUNT_BALANCE);
   double riskMoney = balance * InpRiskPercent / 100.0;

   double tickValue = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_VALUE);
   double tickSize  = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_TICK_SIZE);
   if(tickSize <= 0 || tickValue <= 0) return NormalizeLot(InpLotSize);

   double lossPerLot = (slDistance / tickSize) * tickValue;
   if(lossPerLot <= 0) return NormalizeLot(InpLotSize);

   double lots = riskMoney / lossPerLot;
   return NormalizeLot(lots);
}

//+------------------------------------------------------------------+
//| 规范化手数                                                        |
//+------------------------------------------------------------------+
double NormalizeLot(double lots)
{
   double minLot = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double maxLot = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   double step   = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   if(step <= 0) step = 0.01;

   lots = MathMax(minLot, MathMin(maxLot, lots));
   lots = MathFloor(lots / step) * step;
   return NormalizeDouble(lots, 2);
}

//+------------------------------------------------------------------+
//| 开仓                                                              |
//+------------------------------------------------------------------+
void OpenTrade(ENUM_ORDER_TYPE type)
{
   double atr[1];
   if(CopyBuffer(hATR, 0, 0, 1, atr) < 1) return;
   if(atr[0] <= 0) return;

   double slDist = atr[0] * InpSLMultiplier;
   double tpDist = atr[0] * InpTPMultiplier;

   double price, sl, tp;
   if(type == ORDER_TYPE_BUY) {
      price = symInfo.Ask();
      sl = NormalizePrice(price - slDist);
      tp = NormalizePrice(price + tpDist);
   } else {
      price = symInfo.Bid();
      sl = NormalizePrice(price + slDist);
      tp = NormalizePrice(price - tpDist);
   }

   double lots = CalculateLotSize(slDist);
   if(lots <= 0) return;

   bool ok = false;
   if(type == ORDER_TYPE_BUY)
      ok = trade.Buy(lots, _Symbol, price, sl, tp, "GoldQuantPro-BUY");
   else
      ok = trade.Sell(lots, _Symbol, price, sl, tp, "GoldQuantPro-SELL");

   if(ok) {
      g_lastOrderBar = iTime(_Symbol, _Period, 0);
      PrintFormat("开仓成功 %s %.2f手 @%.5f SL=%.5f TP=%.5f",
                  (type==ORDER_TYPE_BUY?"BUY":"SELL"), lots, price, sl, tp);
   } else {
      PrintFormat("开仓失败: %d %s", trade.ResultRetcode(),
                  trade.ResultRetcodeDescription());
   }
}

//+------------------------------------------------------------------+
//| 管理持仓:保本/移动止损/部分平仓                                    |
//+------------------------------------------------------------------+
void ManagePositions()
{
   double atr[1];
   if(CopyBuffer(hATR, 0, 0, 1, atr) < 1) return;
   if(atr[0] <= 0) return;

   double beLevel    = atr[0] * InpBreakEvenAt;
   double trailStart = atr[0] * InpTrailingStart;
   double trailStep  = atr[0] * InpTrailingStep;

   for(int i = PositionsTotal() - 1; i >= 0; i--) {
      if(!posInfo.SelectByIndex(i)) continue;
      if(posInfo.Symbol() != _Symbol) continue;
      if(posInfo.Magic()  != InpMagicNumber) continue;

      ulong  ticket    = posInfo.Ticket();
      double openPrice = posInfo.PriceOpen();
      double curSL     = posInfo.StopLoss();
      double curTP     = posInfo.TakeProfit();
      double volume    = posInfo.Volume();

      if(posInfo.PositionType() == POSITION_TYPE_BUY) {
         double bid    = symInfo.Bid();
         double profit = bid - openPrice;

         // 保本+部分平仓
         if(profit >= beLevel && (curSL < openPrice || curSL == 0.0)) {
            double newSL = NormalizePrice(openPrice);
            if(InpPartialClosePct > 0 && InpPartialClosePct < 100) {
               double closeVol = NormalizeLot(volume * InpPartialClosePct / 100.0);
               if(closeVol > 0 && closeVol < volume)
                  trade.PositionClosePartial(ticket, closeVol);
            }
            trade.PositionModify(ticket, newSL, curTP);
            continue;
         }

         // 移动止损
         if(profit >= trailStart) {
            double newSL = NormalizePrice(bid - trailStart);
            if(newSL > curSL + trailStep)
               trade.PositionModify(ticket, newSL, curTP);
         }
      }
      else if(posInfo.PositionType() == POSITION_TYPE_SELL) {
         double ask    = symInfo.Ask();
         double profit = openPrice - ask;

         // 保本+部分平仓
         if(profit >= beLevel && (curSL > openPrice || curSL == 0.0)) {
            double newSL = NormalizePrice(openPrice);
            if(InpPartialClosePct > 0 && InpPartialClosePct < 100) {
               double closeVol = NormalizeLot(volume * InpPartialClosePct / 100.0);
               if(closeVol > 0 && closeVol < volume)
                  trade.PositionClosePartial(ticket, closeVol);
            }
            trade.PositionModify(ticket, newSL, curTP);
            continue;
         }

         // 移动止损
         if(profit >= trailStart) {
            double newSL = NormalizePrice(ask + trailStart);
            if(curSL == 0.0 || newSL < curSL - trailStep)
               trade.PositionModify(ticket, newSL, curTP);
         }
      }
   }
}

//+------------------------------------------------------------------+
//| 计算本EA持仓数                                                    |
//+------------------------------------------------------------------+
int CountPositions()
{
   int count = 0;
   for(int i = 0; i < PositionsTotal(); i++) {
      if(!posInfo.SelectByIndex(i)) continue;
      if(posInfo.Symbol() == _Symbol && posInfo.Magic() == InpMagicNumber)
         count++;
   }
   return count;
}

//+------------------------------------------------------------------+
//| 交易时间过滤                                                      |
//+------------------------------------------------------------------+
bool IsTradingTime()
{
   MqlDateTime dt;
   TimeToStruct(TimeCurrent(), dt);

   if(dt.day_of_week == 0 || dt.day_of_week == 6) return false; // 周末
   if(dt.hour < InpStartHour || dt.hour >= InpEndHour) return false;

   if(InpCloseOnFriday && dt.day_of_week == 5 && dt.hour >= InpFridayCloseHour) {
      CloseAllPositions();
      return false;
   }
   return true;
}

//+------------------------------------------------------------------+
//| 点差过滤                                                          |
//+------------------------------------------------------------------+
bool CheckSpread()
{
   if(InpMaxSpread <= 0) return true;
   long spread = SymbolInfoInteger(_Symbol, SYMBOL_SPREAD);
   return spread <= InpMaxSpread;
}

//+------------------------------------------------------------------+
//| K线间隔过滤(防止同根K线连续开仓)                                  |
//+------------------------------------------------------------------+
bool CheckBarInterval()
{
   if(InpMinBarsBetween <= 0) return true;
   if(g_lastOrderBar == 0) return true;
   int barsSince = iBarShift(_Symbol, _Period, g_lastOrderBar);
   return barsSince >= InpMinBarsBetween;
}

//+------------------------------------------------------------------+
//| 风控检查                                                          |
//+------------------------------------------------------------------+
bool CheckRiskLimits()
{
   if(g_tradingHalted) return false;

   double equity = AccountInfoDouble(ACCOUNT_EQUITY);
   if(equity > g_peakEquity) g_peakEquity = equity;

   double dayLoss = (g_dayStartEquity - equity) / g_dayStartEquity * 100.0;
   if(dayLoss >= InpMaxDailyLossPct) {
      PrintFormat("触发单日最大亏损 %.2f%%,停止开新仓", dayLoss);
      CloseAllPositions();
      g_tradingHalted = true;
      return false;
   }

   double drawdown = (g_peakEquity - equity) / g_peakEquity * 100.0;
   if(drawdown >= InpMaxDrawdownPct) {
      PrintFormat("触发最大回撤 %.2f%%,停止开新仓", drawdown);
      CloseAllPositions();
      g_tradingHalted = true;
      return false;
   }
   return true;
}

//+------------------------------------------------------------------+
//| 新日重置                                                          |
//+------------------------------------------------------------------+
void CheckNewDay()
{
   MqlDateTime dtNow, dtDay;
   TimeToStruct(TimeCurrent(), dtNow);
   TimeToStruct(g_currentDay, dtDay);

   if(dtNow.day != dtDay.day) {
      g_dayStartEquity  = AccountInfoDouble(ACCOUNT_EQUITY);
      g_currentDay      = TimeCurrent();
      g_tradingHalted   = false; // 新日重置停仓状态
   }
}

//+------------------------------------------------------------------+
//| 平掉本EA所有仓位                                                  |
//+------------------------------------------------------------------+
void CloseAllPositions()
{
   for(int i = PositionsTotal() - 1; i >= 0; i--) {
      if(!posInfo.SelectByIndex(i)) continue;
      if(posInfo.Symbol() != _Symbol) continue;
      if(posInfo.Magic()  != InpMagicNumber) continue;
      trade.PositionClose(posInfo.Ticket());
   }
}

//+------------------------------------------------------------------+
//| 价格规范化                                                        |
//+------------------------------------------------------------------+
double NormalizePrice(double price)
{
   int digits = (int)SymbolInfoInteger(_Symbol, SYMBOL_DIGITS);
   return NormalizeDouble(price, digits);
}
//+------------------------------------------------------------------+
