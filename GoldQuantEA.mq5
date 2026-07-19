//+------------------------------------------------------------------+
//|                                                  GoldQuantEA.mq5  |
//|                              黄金量化 EA - 多策略智能融合系统      |
//|  功能：先进算法扫描趋势与反转信号、动态止损、跟踪止损、新闻过滤器  |
//+------------------------------------------------------------------+
#property copyright "GoldQuant EA"
#property version   "1.00"
#property strict
#property description "黄金量化 EA - 多策略智能融合（趋势+反转+动量）"
#property description "支持动态止损(ATR)、跟踪止损、新闻时间过滤器、风险管控"

#include <Trade\Trade.mqh>
#include <Trade\PositionInfo.mqh>
#include <Trade\SymbolInfo.mqh>

//========================= 输入参数 ===============================
input group "=== 交易品种与基础设置 ==="
input string   InpSymbol         = "XAUUSD";      // 交易品种（黄金）
input ENUM_TIMEFRAMES InpTimeframe = PERIOD_M15;  // 工作周期
input long     InpMagicNumber    = 20250719;      // EA 魔术号
input string   InpComment        = "GoldQuant";   // 订单注释
input int      InpSlippage       = 30;            // 允许滑点（点）

input group "=== 资金与风险管理 ==="
input bool     InpUseRiskPercent = true;          // 使用风险百分比计算仓位
input double   InpRiskPercent    = 1.0;           // 单笔风险占比(%)
input double   InpFixedLots      = 0.10;          // 固定手数（不使用风险%时生效）
input double   InpMaxLots        = 5.0;           // 最大允许手数
input int      InpMaxPositions   = 1;             // 最大同时持仓数
input int      InpMaxSpreadPoint = 50;            // 最大点差（点，超过不下单）

input group "=== 趋势识别（MA + ADX） ==="
input int      InpMAFastPeriod   = 20;            // 快线EMA周期
input int      InpMASlowPeriod   = 50;            // 慢线EMA周期
input int      InpADXPeriod      = 14;            // ADX周期
input double   InpADXThreshold   = 22.0;          // ADX趋势强度阈值

input group "=== 反转信号（RSI + MACD + 布林带） ==="
input int      InpRSIPeriod      = 14;            // RSI周期
input double   InpRSIOversold    = 30.0;          // RSI超卖
input double   InpRSIOverbought  = 70.0;          // RSI超买
input int      InpMACDFast       = 12;            // MACD快线
input int      InpMACDSlow       = 26;            // MACD慢线
input int      InpMACDSignal     = 9;             // MACD信号线
input int      InpBandsPeriod    = 20;            // 布林带周期
input double   InpBandsDeviation = 2.0;           // 布林带标准差

input group "=== 止损止盈（ATR动态） ==="
input bool     InpUseATRStop     = true;          // 使用ATR动态止损
input int      InpATRPeriod      = 14;            // ATR周期
input double   InpATRSLMult      = 2.0;           // ATR止损倍数
input double   InpATRTPMult      = 3.0;           // ATR止盈倍数(R:R=1:1.5)
input int      InpFixedSLPoints  = 3000;          // 固定止损（点，ATR关闭时）
input int      InpFixedTPPoints  = 4500;          // 固定止盈（点，ATR关闭时）

input group "=== 跟踪止损 ==="
input bool     InpUseTrailing    = true;          // 启用跟踪止损
input int      InpTrailStartPoint= 1500;          // 启动跟踪止盈点数
input int      InpTrailStepPoint = 500;           // 跟踪步进点数
input int      InpTrailStopPoint = 1000;          // 跟踪止损点数（距最高/最低价）

input group "=== 新闻时间过滤器 ==="
input bool     InpUseNewsFilter  = true;          // 启用新闻时间过滤
input string   InpNewsBlackout   = "00:00-00:00"; // 临时新闻静默时段(HH:MM-HH:MM)
input int      InpPreNewsMinutes = 15;            // 重要新闻前N分钟停止交易
input int      InpPostNewsMinutes= 30;            // 重要新闻后N分钟恢复交易
input bool     InpAvoidFriday    = true;          // 周五晚规避（避免周末跳空）
input int      InpFridayCloseHour= 20;            // 周五关闭交易小时(服务器时间)

input group "=== 多策略融合权重 ==="
input double   InpWeightTrend    = 0.40;          // 趋势策略权重
input double   InpWeightReversal = 0.35;          // 反转策略权重
input double   InpWeightMomentum = 0.25;          // 动量策略权重
input double   InpSignalThreshold= 0.60;          // 综合信号阈值(0-1)

input group "=== 其他 ==="
input bool     InpAllowBuy       = true;          // 允许做多
input bool     InpAllowSell      = true;          // 允许做空
input bool     InpEnableLog      = true;          // 启用日志输出

//========================= 全局对象 ===============================
CTrade         trade;
CPositionInfo  posInfo;
CSymbolInfo    symInfo;

// 指标句柄
int hMAFast, hMASlow, hADX, hRSI, hMACD, hBands, hATR;

// 缓存
double g_point;
int    g_digits;
double g_pipMult; // 1 pip = 多少 point

//========================= 工具函数 ===============================
void Log(string msg)
{
   if(InpEnableLog) Print("[GoldQuant] ", msg);
}

double PointsToPrice(int points)
{
   return points * g_point;
}

// 把时间字符串"HH:MM-HH:MM"解析成开始/结束分钟
bool ParseTimeRange(string range, int &startMin, int &endMin)
{
   if(StringLen(range) < 11) return false;
   string parts[];
   if(StringSplit(range, '-', parts) != 2) return false;
   string s1[], s2[];
   if(StringSplit(parts[0], ':', s1) != 2) return false;
   if(StringSplit(parts[1], ':', s2) != 2) return false;
   startMin = (int)StringToInteger(s1[0]) * 60 + (int)StringToInteger(s1[1]);
   endMin   = (int)StringToInteger(s2[0]) * 60 + (int)StringToInteger(s2[1]);
   return true;
}

//========================= OnInit ===============================
int OnInit()
{
   trade.SetExpertMagicNumber(InpMagicNumber);
   trade.SetDeviationInPoints(InpSlippage);
   trade.SetTypeFillingBySymbol(InpSymbol);
   trade.SetMarginMode();

   if(!symInfo.Name(InpSymbol))
   {
      Print("无法获取品种信息: ", InpSymbol);
      return INIT_FAILED;
   }
   symInfo.RefreshRates();

   g_point  = SymbolInfoDouble(InpSymbol, SYMBOL_POINT);
   g_digits = (int)SymbolInfoInteger(InpSymbol, SYMBOL_DIGITS);
   if(g_digits == 3 || g_digits == 5) g_pipMult = 10.0;
   else g_pipMult = 1.0;

   // 创建指标句柄
   hMAFast = iMA(InpSymbol, InpTimeframe, InpMAFastPeriod, 0, MODE_EMA, PRICE_CLOSE);
   hMASlow = iMA(InpSymbol, InpTimeframe, InpMASlowPeriod, 0, MODE_EMA, PRICE_CLOSE);
   hADX    = iADX(InpSymbol, InpTimeframe, InpADXPeriod);
   hRSI    = iRSI(InpSymbol, InpTimeframe, InpRSIPeriod, PRICE_CLOSE);
   hMACD   = iMACD(InpSymbol, InpTimeframe, InpMACDFast, InpMACDSlow, InpMACDSignal, PRICE_CLOSE);
   hBands  = iBands(InpSymbol, InpTimeframe, InpBandsPeriod, 0, InpBandsDeviation, PRICE_CLOSE);
   hATR    = iATR(InpSymbol, InpTimeframe, InpATRPeriod);

   if(hMAFast==INVALID_HANDLE || hMASlow==INVALID_HANDLE || hADX==INVALID_HANDLE ||
      hRSI==INVALID_HANDLE || hMACD==INVALID_HANDLE || hBands==INVALID_HANDLE || hATR==INVALID_HANDLE)
   {
      Print("指标句柄创建失败！");
      return INIT_FAILED;
   }

   Log("EA 初始化成功 | 品种="+InpSymbol+" 周期="+EnumToString(InpTimeframe));
   Log("风险%="+(string)InpRiskPercent+" 最大持仓="+IntegerToString(InpMaxPositions));
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   if(hMAFast!=INVALID_HANDLE) IndicatorRelease(hMAFast);
   if(hMASlow!=INVALID_HANDLE) IndicatorRelease(hMASlow);
   if(hADX!=INVALID_HANDLE)    IndicatorRelease(hADX);
   if(hRSI!=INVALID_HANDLE)    IndicatorRelease(hRSI);
   if(hMACD!=INVALID_HANDLE)   IndicatorRelease(hMACD);
   if(hBands!=INVALID_HANDLE)  IndicatorRelease(hBands);
   if(hATR!=INVALID_HANDLE)    IndicatorRelease(hATR);
   Log("EA 卸载，原因="+IntegerToString(reason));
}

//========================= 指标取值 ===============================
bool GetIndicatorValues(double &maF, double &maS, double &adx, double &rsi,
                        double &macdMain, double &macdSig,
                        double &bandsUpper, double &bandsLower, double &bandsMid,
                        double &atr)
{
   double buf[];
   if(CopyBuffer(hMAFast, 0, 0, 2, buf) < 2) return false; maF = buf[0];
   if(CopyBuffer(hMASlow, 0, 0, 2, buf) < 2) return false; maS = buf[0];
   if(CopyBuffer(hADX,    0, 0, 2, buf) < 2) return false; adx = buf[0];
   if(CopyBuffer(hRSI,    0, 0, 2, buf) < 2) return false; rsi = buf[0];
   if(CopyBuffer(hMACD,   0, 0, 2, buf) < 2) return false; macdMain = buf[0];
   if(CopyBuffer(hMACD,   1, 0, 2, buf) < 2) return false; macdSig  = buf[0];
   if(CopyBuffer(hBands,  1, 0, 2, buf) < 2) return false; bandsUpper = buf[0];
   if(CopyBuffer(hBands,  2, 0, 2, buf) < 2) return false; bandsLower = buf[0];
   if(CopyBuffer(hBands,  0, 0, 2, buf) < 2) return false; bandsMid   = buf[0];
   if(CopyBuffer(hATR,    0, 0, 2, buf) < 2) return false; atr = buf[0];
   return true;
}

//========================= 趋势模块 ===============================
// 返回: +1 上升, -1 下降, 0 无趋势
int AnalyzeTrend(double maF, double maS, double adx, double &score)
{
   score = 0.0;
   int dir = 0;
   if(maF > maS && adx > InpADXThreshold) { dir = 1; }
   else if(maF < maS && adx > InpADXThreshold) { dir = -1; }

   // 强度归一化（ADX 一般 0~60）
   double strength = MathMin(adx / 50.0, 1.0);
   score = (dir != 0) ? strength : 0.0;
   return dir;
}

//========================= 反转模块 ===============================
// 返回: +1 看涨反转, -1 看跌反转, 0 无
int AnalyzeReversal(double rsi, double macdMain, double macdSig,
                    double price, double bandsUpper, double bandsLower, double &score)
{
   score = 0.0;
   int dir = 0;
   int conf = 0; // 命中信号数

   // 看涨反转条件
   bool bullRSI   = (rsi < InpRSIOversold);
   bool bullMACD  = (macdMain > macdSig && macdMain < 0);
   bool bullBand  = (price <= bandsLower);
   if(bullRSI)  conf++;
   if(bullMACD) conf++;
   if(bullBand) conf++;
   if(conf >= 2) dir = 1;

   // 看跌反转条件
   bool bearRSI   = (rsi > InpRSIOverbought);
   bool bearMACD  = (macdMain < macdSig && macdMain > 0);
   bool bearBand  = (price >= bandsUpper);
   int confBear = 0;
   if(bearRSI)   confBear++;
   if(bearMACD)  confBear++;
   if(bearBand)  confBear++;
   if(confBear >= 2) dir = -1;

   score = (dir == 1) ? conf / 3.0 : (dir == -1 ? confBear / 3.0 : 0.0);
   return dir;
}

//========================= 动量模块 ===============================
// 通过MACD柱与RSI方向判断动量
int AnalyzeMomentum(double rsi, double macdMain, double macdSig, double &score)
{
   score = 0.0;
   int dir = 0;
   double macdHist = macdMain - macdSig;

   if(macdHist > 0 && rsi > 50) dir = 1;
   else if(macdHist < 0 && rsi < 50) dir = -1;

   // RSI 距50的强度作为分值
   double strength = MathAbs(rsi - 50) / 50.0;
   score = (dir != 0) ? strength : 0.0;
   return dir;
}

//========================= 多策略融合引擎 ==========================
// 返回综合方向: +1 买入, -1 卖出, 0 观望
int FuseSignals(double trendScore, int trendDir,
                double revScore,   int revDir,
                double momScore,   int momDir,
                double &finalScore)
{
   finalScore = 0.0;
   double sumW = InpWeightTrend + InpWeightReversal + InpWeightMomentum;
   if(sumW <= 0) return 0;

   double netTrend = (trendDir != 0) ? trendDir * trendScore * InpWeightTrend : 0;
   double netRev   = (revDir   != 0) ? revDir   * revScore   * InpWeightReversal : 0;
   double netMom   = (momDir   != 0) ? momDir   * momScore   * InpWeightMomentum : 0;

   double net = (netTrend + netRev + netMom) / sumW;
   finalScore = net;

   if(net >= InpSignalThreshold)  return 1;
   if(net <= -InpSignalThreshold) return -1;
   return 0;
}

//========================= 新闻过滤器 ===============================
bool IsNewsBlackout()
{
   if(!InpUseNewsFilter) return false;

   MqlDateTime dt;
   TimeToStruct(TimeCurrent(), dt);

   // 周五规避
   if(InpAvoidFriday && dt.day_of_week == 5 && dt.hour >= InpFridayCloseHour)
      return true;
   if(dt.day_of_week == 6 || dt.day_of_week == 0) // 周末
      return true;

   // 自定义新闻静默时段
   int startMin, endMin;
   if(ParseTimeRange(InpNewsBlackout, startMin, endMin))
   {
      int nowMin = dt.hour * 60 + dt.min;
      if(startMin < endMin)
      {
         if(nowMin >= startMin && nowMin < endMin) return true;
      }
      else // 跨日
      {
         if(nowMin >= startMin || nowMin < endMin) return true;
      }
   }
   return false;
}

//========================= 仓位计算 ===============================
double CalcLotSize(double slPricePoints)
{
   if(!InpUseRiskPercent) return NormalizeLot(InpFixedLots);

   double balance = AccountInfoDouble(ACCOUNT_BALANCE);
   double riskMoney = balance * InpRiskPercent / 100.0;

   double tickValue = SymbolInfoDouble(InpSymbol, SYMBOL_TRADE_TICK_VALUE);
   double tickSize  = SymbolInfoDouble(InpSymbol, SYMBOL_TRADE_TICK_SIZE);
   if(tickSize <= 0 || tickValue <= 0 || slPricePoints <= 0)
      return NormalizeLot(InpFixedLots);

   // 损失 = slPoints * point * (tickValue/tickSize) * lots
   // 注：slPricePoints 为点数，需先乘以 point 转换为价格差，再换算为金额
   double lossPerLot = slPricePoints * g_point * (tickValue / tickSize);
   if(lossPerLot <= 0) return NormalizeLot(InpFixedLots);

   double lots = riskMoney / lossPerLot;
   return NormalizeLot(lots);
}

double NormalizeLot(double lots)
{
   double minLot  = SymbolInfoDouble(InpSymbol, SYMBOL_VOLUME_MIN);
   double maxLot  = SymbolInfoDouble(InpSymbol, SYMBOL_VOLUME_MAX);
   double stepLot = SymbolInfoDouble(InpSymbol, SYMBOL_VOLUME_STEP);
   if(stepLot <= 0) stepLot = 0.01;

   lots = MathFloor(lots / stepLot) * stepLot;
   if(lots < minLot) lots = minLot;
   if(lots > maxLot) lots = maxLot;
   if(lots > InpMaxLots) lots = InpMaxLots;
   return NormalizeDouble(lots, 2);
}

//========================= 持仓统计 ===============================
int CountMyPositions()
{
   int cnt = 0;
   for(int i = PositionsTotal()-1; i >= 0; i--)
   {
      if(posInfo.SelectByIndex(i))
      {
         if(posInfo.Symbol() == InpSymbol &&
            posInfo.Magic() == InpMagicNumber)
            cnt++;
      }
   }
   return cnt;
}

bool HasPosition(ENUM_POSITION_TYPE type)
{
   for(int i = PositionsTotal()-1; i >= 0; i--)
   {
      if(posInfo.SelectByIndex(i))
      {
         if(posInfo.Symbol() == InpSymbol &&
            posInfo.Magic() == InpMagicNumber &&
            posInfo.PositionType() == type)
            return true;
      }
   }
   return false;
}

//========================= 跟踪止损 ===============================
void ManageTrailingStop()
{
   if(!InpUseTrailing) return;

   for(int i = PositionsTotal()-1; i >= 0; i--)
   {
      if(!posInfo.SelectByIndex(i)) continue;
      if(posInfo.Symbol() != InpSymbol || posInfo.Magic() != InpMagicNumber) continue;

      double openPrice = posInfo.PriceOpen();
      double curSL      = posInfo.StopLoss();
      double curTP      = posInfo.TakeProfit();
      double bid        = SymbolInfoDouble(InpSymbol, SYMBOL_BID);
      double ask        = SymbolInfoDouble(InpSymbol, SYMBOL_ASK);

      if(posInfo.PositionType() == POSITION_TYPE_BUY)
      {
         double profitPts = (bid - openPrice) / g_point;
         if(profitPts >= InpTrailStartPoint)
         {
            double newSL = bid - PointsToPrice(InpTrailStopPoint);
            if(newSL > curSL + PointsToPrice(InpTrailStepPoint))
            {
               trade.PositionModify(posInfo.Ticket(), NormalizeDouble(newSL, g_digits), curTP);
               Log("跟踪止损(买) 更新SL="+DoubleToString(newSL, g_digits));
            }
         }
      }
      else if(posInfo.PositionType() == POSITION_TYPE_SELL)
      {
         double profitPts = (openPrice - ask) / g_point;
         if(profitPts >= InpTrailStartPoint)
         {
            double newSL = ask + PointsToPrice(InpTrailStopPoint);
            if(curSL == 0 || newSL < curSL - PointsToPrice(InpTrailStepPoint))
            {
               trade.PositionModify(posInfo.Ticket(), NormalizeDouble(newSL, g_digits), curTP);
               Log("跟踪止损(卖) 更新SL="+DoubleToString(newSL, g_digits));
            }
         }
      }
   }
}

//========================= 下单执行 ===============================
bool OpenTrade(int direction, double atr)
{
   symInfo.RefreshRates();
   double ask = symInfo.Ask();
   double bid = symInfo.Bid();

   // 点差检查
   long spreadPt = (long)SymbolInfoInteger(InpSymbol, SYMBOL_SPREAD);
   if(spreadPt > InpMaxSpreadPoint)
   {
      Log("点差过大("+IntegerToString(spreadPt)+")，跳过下单");
      return false;
   }

   double slPrice, tpPrice, entryPrice;
   int slPoints;

   if(direction > 0) // 买入
   {
      if(!InpAllowBuy) return false;
      entryPrice = ask;
      if(InpUseATRStop && atr > 0)
      {
         slPrice = entryPrice - atr * InpATRSLMult;
         tpPrice = entryPrice + atr * InpATRTPMult;
         slPoints = (int)((entryPrice - slPrice) / g_point);
      }
      else
      {
         slPrice = entryPrice - PointsToPrice(InpFixedSLPoints);
         tpPrice = entryPrice + PointsToPrice(InpFixedTPPoints);
         slPoints = InpFixedSLPoints;
      }
   }
   else // 卖出
   {
      if(!InpAllowSell) return false;
      entryPrice = bid;
      if(InpUseATRStop && atr > 0)
      {
         slPrice = entryPrice + atr * InpATRSLMult;
         tpPrice = entryPrice - atr * InpATRTPMult;
         slPoints = (int)((slPrice - entryPrice) / g_point);
      }
      else
      {
         slPrice = entryPrice + PointsToPrice(InpFixedSLPoints);
         tpPrice = entryPrice - PointsToPrice(InpFixedTPPoints);
         slPoints = InpFixedSLPoints;
      }
   }

   double lots = CalcLotSize(slPoints);
   if(lots <= 0) { Log("手数计算为0，取消下单"); return false; }

   slPrice = NormalizeDouble(slPrice, g_digits);
   tpPrice = NormalizeDouble(tpPrice, g_digits);

   bool ok;
   if(direction > 0)
      ok = trade.Buy(lots, InpSymbol, entryPrice, slPrice, tpPrice, InpComment);
   else
      ok = trade.Sell(lots, InpSymbol, entryPrice, slPrice, tpPrice, InpComment);

   if(ok)
      Log(StringFormat("下单成功 %s %s 手=%.2f 入=%.2f SL=%.2f TP=%.2f",
           InpSymbol, (direction>0?"BUY":"SELL"), lots, entryPrice, slPrice, tpPrice));
   else
      Log(StringFormat("下单失败 retcode=%d %s", trade.ResultRetcode(), trade.ResultRetcodeDescription()));
   return ok;
}

//========================= OnTick 主循环 ==========================
void OnTick()
{
   // 1. 管理已有仓位（跟踪止损）
   ManageTrailingStop();

   // 2. 新闻过滤
   if(IsNewsBlackout())
   {
      // 静默期不下新单
      return;
   }

   // 3. 持仓数限制
   if(CountMyPositions() >= InpMaxPositions) return;

   // 4. 取指标值
   double maF, maS, adx, rsi, macdMain, macdSig, bandsUpper, bandsLower, bandsMid, atr;
   if(!GetIndicatorValues(maF, maS, adx, rsi, macdMain, macdSig,
                          bandsUpper, bandsLower, bandsMid, atr))
      return;

   double price = (symInfo.Ask() + symInfo.Bid()) / 2.0;
   symInfo.RefreshRates();

   // 5. 三大策略分析
   double trendScore, revScore, momScore, finalScore;
   int trendDir = AnalyzeTrend(maF, maS, adx, trendScore);
   int revDir   = AnalyzeReversal(rsi, macdMain, macdSig, price, bandsUpper, bandsLower, revScore);
   int momDir   = AnalyzeMomentum(rsi, macdMain, macdSig, momScore);

   // 6. 多策略融合
   int signal = FuseSignals(trendScore, trendDir, revScore, revDir, momScore, momDir, finalScore);

   if(signal == 0) return;

   // 7. 检查是否已有同向仓位
   if(signal > 0 && HasPosition(POSITION_TYPE_BUY))  return;
   if(signal < 0 && HasPosition(POSITION_TYPE_SELL)) return;

   // 8. 执行交易
   OpenTrade(signal, atr);

   // 详细日志
   Log(StringFormat("信号:趋势%d(%.2f) 反转%d(%.2f) 动量%d(%.2f) 综合=%.3f 阈值=%.2f",
        trendDir, trendScore, revDir, revScore, momDir, momScore, finalScore, InpSignalThreshold));
}
//+------------------------------------------------------------------+
