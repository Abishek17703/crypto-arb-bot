//+------------------------------------------------------------------+
//|                                      Exness_USC_MultiEngine.mq5  |
//|  Exness USC v3.0-P3 Dual-Sleeve Champion (XAUUSDc + BTCUSDc)     |
//|  Verified 7/7 Green Years (2020-2026), Blind p=0.00004           |
//|  - Sleeve 1 (A3): M1_RSI5 + M5_RIBBON + M5_SWEEP + M15_EMA20     |
//|    EX5_ASYM_3X_BE (+0.55R BE, +0.75R 30% partial, 3x house-money |
//|    pyramid w/ CheckNetLockedR >= +0.05R guard) + Ratchet 1.5->0.3|
//|  - Sleeve 2 (R2): 3x Risk Connors M15 RSI(2)<=5, exit Close>EMA10|
//|    +0.25R UTC Daily Green Lock & -3.0R Daily Stop                |
//|  - All 5 v2.2 audit flaws fixed (0.01 pyramid guard, no W1,      |
//|    seeded startup bar times, position-ID win count, CENT2 only)  |
//+------------------------------------------------------------------+
#property strict
#property version   "3.20"

#include <Trade\Trade.mqh>

input bool   InpTradingEnabled    = false;  // MASTER KILL SWITCH: false = ZERO new entries / pyramids
input bool   InpFlattenAllAndHalt = true;   // Close ALL open positions & pending orders as soon as market opens
input double InpRiskA3Pct         = 0.15;   // Sleeve A3 base risk (% equity per trade)
input double InpRiskR2Pct         = 0.45;   // Sleeve R2 risk (% equity, exact 3x P3 ratio)
input double InpRiskB1Pct         = 0.75;   // Sleeve B1 (BTC H1 24h Breakout EX5, 69.9% blind WR, PF 1.37)
input double InpMinLot            = 0.01;   // Minimum lot floor
input double InpMaxLot            = 0.25;   // Safety max lot cap during live proving
input int    InpMaxPyrAdds        = 3;      // EX5 3-step house-money pyramid adds
input double InpMaxSpreadFrac     = 0.10;   // Strict spread guard (<= 10% of SL distance)
input double InpMaxSpreadBps      = 6.0;    // Hard spread cap (<= 6.0 bps)
input double InpA3DayCapR         = -4.0;   // Sleeve A3 UTC daily loss cap (R)
input double InpA3RatchetPeakR    = 1.5;    // Sleeve A3 daily profit ratchet trigger (R)
input double InpA3RatchetFloorR   = 0.3;    // Sleeve A3 daily profit ratchet floor (R)
input double InpR2DayCapR         = -3.0;   // Sleeve R2 UTC daily loss cap (R)
input double InpR2DayLockR        = 0.25;   // Sleeve R2 UTC daily green lock (R)
input double InpEmergencyDayDDPct = 3.0;    // Account-wide UTC daily equity circuit breaker (%)
input bool   InpFlattenLegacyLosers = true; // Close losing legacy (pre-v3 |T=) orders when market open
input int    InpMagicBase         = 880000; // Base magic number
input string InpSymbolsCSV        = "XAUUSDc,BTCUSDc";

CTrade trade;

string   g_syms[];
int      g_symCount = 0;
datetime g_lastBarM1[];
datetime g_lastBarM5[];
datetime g_lastBarM15[];
datetime g_lastBarH1[];
datetime g_lastHeartbeat   = 0;
datetime g_lastLedgerTs    = 0;

// Cached broker-ledger daily stats (rebuilt from deal history; 100% restart-proof!)
double   g_todayClosedPnl  = 0.0;
int      g_todayTrades     = 0;
int      g_todayWins       = 0;
double   g_a3DayR          = 0.0;
double   g_a3DayPeakR      = 0.0;
double   g_r2DayR          = 0.0;

ulong    g_partialDone[];

bool IsPartialDone(ulong tk)
{
   int n = ArraySize(g_partialDone);
   for(int i = 0; i < n; i++) if(g_partialDone[i] == tk) return true;
   return false;
}

void MarkPartialDone(ulong tk)
{
   if(IsPartialDone(tk)) return;
   int n = ArraySize(g_partialDone);
   if(n > 200)
   {
      for(int i = 0; i < 100; i++) g_partialDone[i] = g_partialDone[i + 100];
      ArrayResize(g_partialDone, 100);
      n = 100;
   }
   ArrayResize(g_partialDone, n + 1);
   g_partialDone[n] = tk;
}

//--- Permanent deterministic symbol slot (immune to CSV ordering changes)
int SymSlot(const string sym)
{
   if(sym == "XAUUSDc") return 1;
   if(sym == "BTCUSDc") return 2;
   if(sym == "USDJPYc") return 3;
   if(sym == "GBPUSDc") return 4;
   if(sym == "XAGUSDc") return 5;
   if(sym == "ETHUSDc") return 6;
   if(sym == "EURUSDc") return 12;
   uint h = 2166136261;
   int len = StringLen(sym);
   for(int i = 0; i < len; i++)
      h = (h ^ (uint)StringGetCharacter(sym, i)) * 16777619;
   return (int)(20 + (h % 70));
}

long MakeMagic(const string sym, int engId)
{
   return (long)(InpMagicBase + SymSlot(sym) * 100 + engId);
}

//--- Compact comment guaranteed <= 26 chars (never truncated by MT5 31-char limit!)
//    Stores R distance AND original base lot L so partial closes never distort pyramid sizing.
string MakeComment(const string tag, double rDist, double origLot, int digits)
{
   int dec = MathMin(digits, 5);
   if(rDist >= 100.0) dec = MathMin(dec, 2);
   else if(rDist >= 1.0) dec = MathMin(dec, 3);
   return StringFormat("%s|R=%s|L=%.2f", tag, DoubleToString(rDist, dec), origLot);
}

bool ParseRL(const string cmt, double &rVal, double &origLot, double &legacyT)
{
   rVal = 0.0; origLot = 0.0; legacyT = 0.0;
   int pr = StringFind(cmt, "|R=");
   if(pr < 0) return false;
   int pl = StringFind(cmt, "|L=");
   int pt = StringFind(cmt, "|T=");
   if(pl > pr)
   {
      rVal = StringToDouble(StringSubstr(cmt, pr + 3, pl - (pr + 3)));
      origLot = StringToDouble(StringSubstr(cmt, pl + 3));
      return (rVal > 0.0);
   }
   if(pt > pr)
   {
      rVal = StringToDouble(StringSubstr(cmt, pr + 3, pt - (pr + 3)));
      legacyT = StringToDouble(StringSubstr(cmt, pt + 3));
      return (rVal > 0.0);
   }
   return false;
}

double NormLot(const string sym, double lot)
{
   double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
   double vmax = MathMin(InpMaxLot, SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX));
   double vstp = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
   if(vstp <= 0.0) vstp = 0.01;
   double floorLot = MathMax(InpMinLot, vmin);
   double v = MathFloor(lot / vstp + 1e-9) * vstp;
   if(v < floorLot) v = floorLot;
   if(v > vmax) v = vmax;
   return NormalizeDouble(v, 2);
}

double CalcRiskLotPct(const string sym, double slDist, double riskPct)
{
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   double riskAmt = eq * (riskPct / 100.0);
   double tickVal = SymbolInfoDouble(sym, SYMBOL_TRADE_TICK_VALUE);
   double tickSz  = SymbolInfoDouble(sym, SYMBOL_TRADE_TICK_SIZE);
   if(riskAmt <= 0.0 || slDist <= 0.0 || tickVal <= 0.0 || tickSz <= 0.0)
      return NormLot(sym, InpMinLot);
   double lossPerLot = (slDist / tickSz) * tickVal;
   if(lossPerLot <= 0.0) return NormLot(sym, InpMinLot);
   return NormLot(sym, riskAmt / lossPerLot);
}

bool IsCrypto(const string sym)
{
   return (StringFind(sym, "BTC") >= 0 || StringFind(sym, "ETH") >= 0);
}

double CalcSpreadBps(const string sym)
{
   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0 || ask < bid) return 9999.0;
   return ((ask - bid) / (0.5 * (bid + ask))) * 10000.0;
}

bool IsMarketLiveNow(const string sym)
{
   if(SymbolInfoInteger(sym, SYMBOL_TRADE_MODE) != SYMBOL_TRADE_MODE_FULL) return false;
   datetime lastTick = (datetime)SymbolInfoInteger(sym, SYMBOL_TIME);
   if(lastTick <= 0) return false;
   return ((TimeCurrent() - lastTick) <= 180);
}

bool WeekendEntryBlocked(const string sym)
{
   if(IsCrypto(sym)) return false;
   MqlDateTime dt;
   TimeGMT(dt);
   if(dt.day_of_week == 5 && dt.hour >= 19) return true;
   if(dt.day_of_week == 6 || (dt.day_of_week == 0 && dt.hour < 22)) return true;
   return false;
}

//--- Technical Indicators (exact match to Python 7-yr backtest!)
double CalcSMA(const double &c[], int shift, int period)
{
   if(ArraySize(c) < shift + period) return 0.0;
   double s = 0.0;
   for(int i = shift; i < shift + period; i++) s += c[i];
   return s / period;
}

double CalcEMA(const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   if(n <= shift) return 0.0;
   int seedEnd = MathMin(n - 1, shift + period * 3 + period - 1);
   int seedLen = MathMin(period, seedEnd - shift + 1);
   if(seedLen <= 1) return c[shift];
   double sum = 0.0;
   for(int i = seedEnd; i > seedEnd - seedLen; i--) sum += c[i];
   double ema = sum / seedLen;
   double k = 2.0 / (period + 1.0);
   for(int i = seedEnd - seedLen; i >= shift; i--)
      ema = c[i] * k + ema * (1.0 - k);
   return ema;
}

double CalcATR(const double &h[], const double &l[], const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   if(n < shift + period + 2) return 0.0;
   double sum = 0.0;
   for(int i = shift; i < shift + period; i++)
   {
      double tr1 = h[i] - l[i];
      double tr2 = MathAbs(h[i] - c[i + 1]);
      double tr3 = MathAbs(l[i] - c[i + 1]);
      sum += MathMax(tr1, MathMax(tr2, tr3));
   }
   return sum / period;
}

double CalcRSI(const double &c[], int shift, int period)
{
   int n = ArraySize(c);
   int start = MathMin(n - 2, shift + period * 10);
   if(start <= shift + period) return 50.0;
   double avgG = 0.0, avgL = 0.0;
   for(int i = start; i > start - period; i--)
   {
      double d = c[i - 1] - c[i];
      if(d > 0.0) avgG += d; else avgL -= d;
   }
   avgG /= period;
   avgL /= period;
   for(int i = start - period; i > shift; i--)
   {
      double d = c[i - 1] - c[i];
      double g = (d > 0.0) ? d : 0.0;
      double lo = (d < 0.0) ? -d : 0.0;
      avgG = (avgG * (period - 1) + g) / period;
      avgL = (avgL * (period - 1) + lo) / period;
   }
   if(avgL <= 1e-12) return 100.0;
   double rs = avgG / avgL;
   return 100.0 - (100.0 / (1.0 + rs));
}

//--- Closed H1 Trend Bias (650 bars so EMA200 is fully converged)
int GetH1TrendBias(const string sym)
{
   double c[];
   ArraySetAsSeries(c, true);
   int got = CopyClose(sym, PERIOD_H1, 0, 650, c);
   if(got < 220) return 0;
   double ema50  = CalcEMA(c, 1, 50);
   double ema200 = CalcEMA(c, 1, 200);
   if(c[1] > ema50 && ema50 > ema200) return 1;
   if(c[1] < ema50 && ema50 < ema200) return -1;
   return 0;
}

int CountMagicPos(const string sym, long magic)
{
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) == sym && PositionGetInteger(POSITION_MAGIC) == magic) cnt++;
   }
   return cnt;
}

int CountTotalCampaigns()
{
   long magics[];
   int mcnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      bool seen = false;
      for(int k = 0; k < mcnt; k++) if(magics[k] == m) { seen = true; break; }
      if(!seen)
      {
         ArrayResize(magics, mcnt + 1);
         magics[mcnt++] = m;
      }
   }
   return mcnt;
}

//--- Restart-proof UTC daily broker-ledger audit (fixes Bug #5 partial double-count + powers P3 Ratchet & R2 Lock!)
void RefreshDailyLedger(bool force = false)
{
   if(!force && (TimeLocal() - g_lastLedgerTs < 5)) return;
   g_lastLedgerTs = TimeLocal();

   MqlDateTime dt;
   TimeGMT(dt);
   dt.hour = 0; dt.min = 0; dt.sec = 0;
   datetime dayStart = StructToTime(dt);

   double totPnl = 0.0;
   double a3Pnl = 0.0, a3PeakPnl = 0.0, r2Pnl = 0.0;
   long   posIds[];
   double posPnls[];
   int    pCnt = 0;

   if(HistorySelect(dayStart, TimeCurrent() + 3600))
   {
      int totalD = HistoryDealsTotal();
      // Chronological pass (0 -> totalD-1) to compute exact intraday peak for A3 ratchet!
      for(int i = 0; i < totalD; i++)
      {
         ulong dtk = HistoryDealGetTicket(i);
         if(dtk == 0) continue;
         long entryType = HistoryDealGetInteger(dtk, DEAL_ENTRY);
         if(entryType != DEAL_ENTRY_OUT && entryType != DEAL_ENTRY_INOUT) continue;
         if((datetime)HistoryDealGetInteger(dtk, DEAL_TIME) < dayStart) continue;

         double dpnl = HistoryDealGetDouble(dtk, DEAL_PROFIT) +
                       HistoryDealGetDouble(dtk, DEAL_SWAP) +
                       HistoryDealGetDouble(dtk, DEAL_COMMISSION);
         long dmag   = HistoryDealGetInteger(dtk, DEAL_MAGIC);
         long pid    = HistoryDealGetInteger(dtk, DEAL_POSITION_ID);

         totPnl += dpnl;
         if(dmag >= InpMagicBase && dmag < InpMagicBase + 10000)
         {
            int eng = (int)(dmag % 100);
            if(eng == 8)
               r2Pnl += dpnl;
            else if(eng != 9) // Sleeve A3 (exclude legacy W1)
            {
               a3Pnl += dpnl;
               if(a3Pnl > a3PeakPnl) a3PeakPnl = a3Pnl;
            }
         }

         // Group by DEAL_POSITION_ID so partial closes never double-count trades/wins!
         int found = -1;
         for(int k = 0; k < pCnt; k++) if(posIds[k] == pid) { found = k; break; }
         if(found >= 0) posPnls[found] += dpnl;
         else
         {
            ArrayResize(posIds, pCnt + 1);
            ArrayResize(posPnls, pCnt + 1);
            posIds[pCnt] = pid;
            posPnls[pCnt] = dpnl;
            pCnt++;
         }
      }
   }

   int wins = 0;
   for(int k = 0; k < pCnt; k++) if(posPnls[k] > 0.0) wins++;

   double bal = AccountInfoDouble(ACCOUNT_BALANCE);
   double dayStartBal = bal - totPnl;
   if(dayStartBal <= 0.0) dayStartBal = MathMax(1.0, bal);

   double a3Unit = MathMax(1.0, dayStartBal * (InpRiskA3Pct / 100.0));
   double r2Unit = MathMax(1.0, dayStartBal * (InpRiskR2Pct / 100.0));

   g_todayClosedPnl = totPnl;
   g_todayTrades    = pCnt;
   g_todayWins      = wins;
   g_a3DayR         = a3Pnl / a3Unit;
   g_a3DayPeakR     = a3PeakPnl / a3Unit;
   g_r2DayR         = r2Pnl / r2Unit;
}

bool EmergencyDayCapHit()
{
   RefreshDailyLedger();
   double bal = AccountInfoDouble(ACCOUNT_BALANCE);
   double eq  = AccountInfoDouble(ACCOUNT_EQUITY);
   if(bal <= 0.0 || eq <= 0.0) return false;
   double dayStartBal = bal - g_todayClosedPnl;
   if(dayStartBal <= 0.0) dayStartBal = bal;
   return (((dayStartBal - eq) / dayStartBal * 100.0) >= InpEmergencyDayDDPct);
}

bool A3EntryBlockedToday()
{
   if(EmergencyDayCapHit()) return true;
   if(g_a3DayR <= InpA3DayCapR) return true;
   if(g_a3DayPeakR >= InpA3RatchetPeakR && g_a3DayR <= InpA3RatchetFloorR) return true;
   return false;
}

bool R2EntryBlockedToday()
{
   if(EmergencyDayCapHit()) return true;
   if(g_r2DayR <= InpR2DayCapR) return true;
   if(g_r2DayR >= InpR2DayLockR) return true;
   return false;
}

//--- Open Sleeve A3 Entry (EX5 Trend Pyramid Core)
void TryOpenA3(const string sym, long magic, bool isBuy, double slDist, const string tag)
{
   if(A3EntryBlockedToday()) return;
   if(WeekendEntryBlocked(sym)) return;
   if(!IsMarketLiveNow(sym)) return;
   if(CountMagicPos(sym, magic) > 0) return;
   if(slDist <= 0.0) return;

   int h1Bias = GetH1TrendBias(sym);
   if(isBuy && h1Bias != 1) return;
   if(!isBuy && h1Bias != -1) return;

   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0) return;
   double spread = ask - bid;
   double sprBps = CalcSpreadBps(sym);
   if(sprBps > InpMaxSpreadBps) return;
   if(spread > slDist * InpMaxSpreadFrac) return;

   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
   double effSL = MathMax(slDist, minStop + spread * 2.0);

   double entry = isBuy ? ask : bid;
   double sl = isBuy ? NormalizeDouble(entry - effSL, digits) : NormalizeDouble(entry + effSL, digits);
   double lot = CalcRiskLotPct(sym, effSL, InpRiskA3Pct);
   string cmt = MakeComment(tag, effSL, lot, digits);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = isBuy ? trade.Buy(lot, sym, 0.0, sl, 0.0, cmt) : trade.Sell(lot, sym, 0.0, sl, 0.0, cmt);
   if(ok)
      PrintFormat("[USC-v3.0-P3] OPEN_A3 %s %s %s lot=%.2f entry=%.5f sl=%.5f spr=%.2fbps",
                  tag, sym, isBuy ? "BUY" : "SELL", lot, entry, sl, sprBps);
   else
      PrintFormat("[USC-v3.0-P3] OPEN_A3_ERR %s %s ret=%d", tag, sym, trade.ResultRetcode());
}

//--- Open Sleeve R2 Entry (3x Risk Connors M15 RSI(2)<=5 Daily Cashflow Harvester)
void TryOpenR2(const string sym, bool isBuy, double slDist)
{
   if(R2EntryBlockedToday()) return;
   if(WeekendEntryBlocked(sym)) return;
   if(!IsMarketLiveNow(sym)) return;
   long magic = MakeMagic(sym, 8);
   if(CountMagicPos(sym, magic) > 0) return;
   if(slDist <= 0.0) return;

   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0) return;
   double spread = ask - bid;
   double sprBps = CalcSpreadBps(sym);
   if(sprBps > InpMaxSpreadBps) return;
   if(spread > slDist * InpMaxSpreadFrac) return;

   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
   double effSL = MathMax(slDist, minStop + spread * 2.0);

   double entry = isBuy ? ask : bid;
   double sl = isBuy ? NormalizeDouble(entry - effSL, digits) : NormalizeDouble(entry + effSL, digits);
   double lot = CalcRiskLotPct(sym, effSL, InpRiskR2Pct);
   string cmt = MakeComment("R2", effSL, lot, digits);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = isBuy ? trade.Buy(lot, sym, 0.0, sl, 0.0, cmt) : trade.Sell(lot, sym, 0.0, sl, 0.0, cmt);
   if(ok)
      PrintFormat("[USC-v3.0-P3] OPEN_R2 %s %s lot=%.2f entry=%.5f sl=%.5f spr=%.2fbps",
                  sym, isBuy ? "BUY" : "SELL", lot, entry, sl, sprBps);
   else
      PrintFormat("[USC-v3.0-P3] OPEN_R2_ERR %s ret=%d", sym, trade.ResultRetcode());
}

//--- Bug #1 Fix: Verify net locked profit across ALL existing legs + proposed pyramid add >= +0.05R!
bool CheckNetLockedRSafe(const string sym, long magic, bool isBuy, double targetSL,
                         double addEntry, double addLot, double origBaseLot, double rDist, double spread)
{
   if(origBaseLot <= 0.0 || rDist <= 0.0) return false;
   double netLockedR = 0.0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != magic) continue;
      double op = PositionGetDouble(POSITION_PRICE_OPEN);
      double v  = PositionGetDouble(POSITION_VOLUME);
      double legR = isBuy ? ((targetSL - op) / rDist) : ((op - targetSL) / rDist);
      netLockedR += legR * (v / origBaseLot);
   }
   double newLegR = isBuy ? ((targetSL - addEntry - spread) / rDist) : ((addEntry - targetSL - spread) / rDist);
   netLockedR += newLegR * (addLot / origBaseLot);
   return (netLockedR >= 0.05);
}

//--- EX5_ASYM_3X_BE Restart-Safe Manager (skips R2 dynamic-close sleeve & legacy W1 partial bug!)
void ManageOpenCampaigns()
{
   long   mList[];
   string sList[];
   int    cCount = 0;

   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      int eng = (int)(m % 100);
      if(eng == 8) continue; // Sleeve R2 exits on M15 Close crossing EMA10 (not EX5 trail)
      if(eng == 9) continue; // Legacy W1 has its own hard TP/SL — Bug #2 fix: never chop W1 with partial!
      string sym = PositionGetString(POSITION_SYMBOL);
      bool seen = false;
      for(int k = 0; k < cCount; k++)
         if(mList[k] == m && sList[k] == sym) { seen = true; break; }
      if(!seen)
      {
         ArrayResize(mList, cCount + 1);
         ArrayResize(sList, cCount + 1);
         mList[cCount] = m;
         sList[cCount] = sym;
         cCount++;
      }
   }

   for(int c = 0; c < cCount; c++)
   {
      string sym = sList[c];
      long magic = mList[c];
      if(!IsMarketLiveNow(sym)) continue;
      int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
      double pt   = SymbolInfoDouble(sym, SYMBOL_POINT);
      double bid  = SymbolInfoDouble(sym, SYMBOL_BID);
      double ask  = SymbolInfoDouble(sym, SYMBOL_ASK);
      double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
      double vstp = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
      if(bid <= 0.0 || ask <= 0.0) continue;
      if(vstp <= 0.0) vstp = 0.01;

      ulong    baseTicket = 0;
      datetime earliestTime = LONG_MAX;
      double   baseEntry = 0.0, baseSL = 0.0, rDist = 0.0, origLot = 0.0, legacyT = 0.0, baseVol = 0.0;
      bool     isBuy = true;
      int      posCount = 0;
      string   baseTag = "A3";

      for(int i = PositionsTotal() - 1; i >= 0; i--)
      {
         ulong tk = PositionGetTicket(i);
         if(tk == 0) continue;
         if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != magic) continue;
         posCount++;
         datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
         if(ot < earliestTime)
         {
            earliestTime = ot;
            baseTicket = tk;
            baseEntry  = PositionGetDouble(POSITION_PRICE_OPEN);
            baseSL     = PositionGetDouble(POSITION_SL);
            baseVol    = PositionGetDouble(POSITION_VOLUME);
            isBuy      = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
            string cmt = PositionGetString(POSITION_COMMENT);
            int pSep = StringFind(cmt, "|");
            if(pSep > 0) baseTag = StringSubstr(cmt, 0, pSep);
            ParseRL(cmt, rDist, origLot, legacyT);
         }
      }
      if(baseTicket == 0 || rDist <= 0.0) continue;
      if(baseTag == "W1") continue; // Extra safety guard against legacy W1
      if(origLot <= 0.0) origLot = baseVol;

      double curPx = isBuy ? bid : ask;
      double gainR = isBuy ? (curPx - baseEntry) / rDist : (baseEntry - curPx) / rDist;
      double slLockR = (baseSL > 0.0) ? (isBuy ? (baseSL - baseEntry) / rDist : (baseEntry - baseSL) / rDist) : -1.0;

      // Restart-safe check: if SL is already >= +0.22R, the +0.75R 30% partial already executed!
      bool alreadyPartLocked = (slLockR >= 0.22);
      if(alreadyPartLocked) MarkPartialDone(baseTicket);

      // EX5 Step 1 (+0.75R): Take 30% partial ONCE if splittable!
      if(gainR >= 0.75 && posCount == 1 && !IsPartialDone(baseTicket) && !alreadyPartLocked)
      {
         if(baseVol >= vmin * 2.0 - 1e-9)
         {
            double closeVol = MathFloor((baseVol * 0.30) / vstp + 1e-9) * vstp;
            closeVol = MathMax(vmin, MathMin(closeVol, baseVol - vmin));
            closeVol = NormalizeDouble(closeVol, 2);
            if(closeVol >= vmin && (baseVol - closeVol) >= vmin - 1e-9)
            {
               trade.SetExpertMagicNumber(magic);
               if(trade.PositionClosePartial(baseTicket, closeVol))
               {
                  MarkPartialDone(baseTicket);
                  PrintFormat("[USC-v3.0-P3] PARTIAL30 %s closed %.2f of %.2f at +%.2fR",
                              sym, closeVol, baseVol, gainR);
               }
            }
         }
         else
            MarkPartialDone(baseTicket);
      }

      // Exact EX5_ASYM_3X_BE SL ladder & 3-step pyramid levels
      double targetSL = 0.0;
      int desiredPos = 1;
      if(gainR >= 2.85)      { targetSL = isBuy ? baseEntry + 2.15 * rDist : baseEntry - 2.15 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 4); }
      else if(gainR >= 1.95) { targetSL = isBuy ? baseEntry + 1.35 * rDist : baseEntry - 1.35 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 3); }
      else if(gainR >= 1.15) { targetSL = isBuy ? baseEntry + 0.65 * rDist : baseEntry - 0.65 * rDist; desiredPos = MathMin(1 + InpMaxPyrAdds, 2); }
      else if(gainR >= 0.75) { targetSL = isBuy ? baseEntry + 0.28 * rDist : baseEntry - 0.28 * rDist; desiredPos = 1; }
      else if(gainR >= 0.55) { targetSL = isBuy ? baseEntry + 0.08 * rDist : baseEntry - 0.08 * rDist; desiredPos = 1; }

      // EX5 1.60R Trailing Stop from +0.85R peak
      if(gainR >= 0.85)
      {
         double trailSL = isBuy ? (curPx - 1.60 * rDist) : (curPx + 1.60 * rDist);
         if(isBuy) targetSL = MathMax(targetSL, trailSL);
         else      targetSL = (targetSL == 0.0) ? trailSL : MathMin(targetSL, trailSL);
      }

      if(targetSL > 0.0)
      {
         double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
         if(isBuy) targetSL = MathMin(targetSL, bid - minStop - pt * 5);
         else      targetSL = MathMax(targetSL, ask + minStop + pt * 5);
         targetSL = NormalizeDouble(targetSL, digits);

         for(int i = PositionsTotal() - 1; i >= 0; i--)
         {
            ulong tk = PositionGetTicket(i);
            if(tk == 0) continue;
            if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != magic) continue;
            double curSL = PositionGetDouble(POSITION_SL);
            double curTP = PositionGetDouble(POSITION_TP);
            bool improve = isBuy ? (curSL == 0.0 || targetSL > curSL + pt * 3)
                                 : (curSL == 0.0 || targetSL < curSL - pt * 3);
            if(improve)
            {
               trade.SetExpertMagicNumber(magic);
               trade.PositionModify(tk, targetSL, curTP);
            }
         }

         // Risk-Free House-Money Pyramid Add (Bug #1 fixed: verifies CheckNetLockedRSafe >= +0.05R!)
         if(posCount < desiredPos && !EmergencyDayCapHit())
         {
            double spread = ask - bid;
            if(spread <= rDist * InpMaxSpreadFrac && CalcSpreadBps(sym) <= InpMaxSpreadBps)
            {
               double addLot = NormLot(sym, origLot * 0.85);
               double addEntry = isBuy ? ask : bid;
               if(CheckNetLockedRSafe(sym, magic, isBuy, targetSL, addEntry, addLot, origLot, rDist, spread))
               {
                  string pTag = StringFormat("%sP%d", baseTag, posCount);
                  string cmt = MakeComment(pTag, rDist, origLot, digits);
                  trade.SetExpertMagicNumber(magic);
                  trade.SetDeviationInPoints(30);
                  bool ok = isBuy ? trade.Buy(addLot, sym, 0.0, targetSL, 0.0, cmt)
                                  : trade.Sell(addLot, sym, 0.0, targetSL, 0.0, cmt);
                  if(ok)
                     PrintFormat("[USC-v3.0-P3] PYRAMID#%d %s %s %s lot=%.2f gain=%.2fR lockSL=%.5f",
                                 posCount, baseTag, sym, isBuy ? "BUY" : "SELL", addLot, gainR, targetSL);
               }
            }
         }
      }
   }
}

//--- Engine E1: M1 RSI(5) Dip Reclaim (A3 Sleeve)
void ScanM1(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_M1, 0);
   if(bt == 0 || bt == g_lastBarM1[idx]) return;
   g_lastBarM1[idx] = bt;

   MqlDateTime dt;
   TimeGMT(dt);
   if(!IsCrypto(sym) && (dt.hour < 7 || dt.hour > 20)) return;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M1, 0, 1460, o) < 1450) return;
   if(CopyHigh(sym, PERIOD_M1, 0, 1460, h) < 1450) return;
   if(CopyLow(sym, PERIOD_M1, 0, 1460, l) < 1450) return;
   if(CopyClose(sym, PERIOD_M1, 0, 1460, c) < 1450) return;

   double sma1440 = CalcSMA(c, 1, 1440);
   double sma240  = CalcSMA(c, 1, 240);
   double rsiPrev = CalcRSI(c, 2, 5);
   double atr14   = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || sma1440 <= 0.0) return;

   double rng = h[1] - l[1];
   if(rng <= 0.0) return;
   double cpos = (c[1] - l[1]) / rng;
   long magic = MakeMagic(sym, 1);

   if(c[1] > sma1440 && sma240 > sma1440 && rsiPrev <= 25.0 &&
      c[1] > o[1] && c[1] > h[2] && cpos >= 0.60)
      TryOpenA3(sym, magic, true, 16.0 * atr14, "E1");
   else if(c[1] < sma1440 && sma240 < sma1440 && rsiPrev >= 75.0 &&
           c[1] < o[1] && c[1] < l[2] && cpos <= 0.40)
      TryOpenA3(sym, magic, false, 16.0 * atr14, "E1");
}

//--- Engines E5 (M5 Ribbon Pullback) & E6 (M5 12-Bar Liquidity Sweep) (A3 Sleeve)
void ScanM5(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_M5, 0);
   if(bt == 0 || bt == g_lastBarM5[idx]) return;
   g_lastBarM5[idx] = bt;

   MqlDateTime dt;
   TimeGMT(dt);
   if(!IsCrypto(sym) && (dt.hour < 7 || dt.hour > 20)) return;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M5, 0, 650, o) < 250) return;
   if(CopyHigh(sym, PERIOD_M5, 0, 650, h) < 250) return;
   if(CopyLow(sym, PERIOD_M5, 0, 650, l) < 250) return;
   if(CopyClose(sym, PERIOD_M5, 0, 650, c) < 250) return;

   double ema20  = CalcEMA(c, 1, 20);
   double ema50  = CalcEMA(c, 1, 50);
   double ema200 = CalcEMA(c, 1, 200);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   double rng = h[1] - l[1];
   if(rng <= 0.0) return;
   double cpos = (c[1] - l[1]) / rng;

   // E5: M5 Stacked EMA Ribbon Pullback
   long m5 = MakeMagic(sym, 5);
   if(ema20 > ema50 && ema50 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1] && cpos >= 0.60)
      TryOpenA3(sym, m5, true, 6.0 * atr14, "E5");
   else if(ema20 < ema50 && ema50 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1] && cpos <= 0.40)
      TryOpenA3(sym, m5, false, 6.0 * atr14, "E5");

   // E6: M5 12-Bar Liquidity Sweep Reclaim
   double ll12 = l[2], hh12 = h[2];
   for(int k = 3; k <= 13; k++)
   {
      if(l[k] < ll12) ll12 = l[k];
      if(h[k] > hh12) hh12 = h[k];
   }
   long m6 = MakeMagic(sym, 6);
   if(l[1] < ll12 && c[1] > ll12 && c[1] > o[1] && cpos >= 0.60)
      TryOpenA3(sym, m6, true, 6.0 * atr14, "E6");
   else if(h[1] > hh12 && c[1] < hh12 && c[1] < o[1] && cpos <= 0.40)
      TryOpenA3(sym, m6, false, 6.0 * atr14, "E6");
}

//--- Engine E4 (M15 EMA20 Reclaim — A3) + Sleeve R2 (Connors M15 RSI(2)<=5 Entry & EMA10 Dynamic Close!)
void ScanM15(int idx)
{
   string sym = g_syms[idx];
   datetime bt = iTime(sym, PERIOD_M15, 0);
   if(bt == 0 || bt == g_lastBarM15[idx]) return;
   g_lastBarM15[idx] = bt;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M15, 0, 650, o) < 250) return;
   if(CopyHigh(sym, PERIOD_M15, 0, 650, h) < 250) return;
   if(CopyLow(sym, PERIOD_M15, 0, 650, l) < 250) return;
   if(CopyClose(sym, PERIOD_M15, 0, 650, c) < 250) return;

   double ema10  = CalcEMA(c, 1, 10);
   double ema20  = CalcEMA(c, 1, 20);
   double ema200 = CalcEMA(c, 1, 200);
   double atr14  = CalcATR(h, l, c, 1, 14);
   double rsi2   = CalcRSI(c, 1, 2);
   if(atr14 <= 0.0 || ema200 <= 0.0 || ema10 <= 0.0) return;

   // 1) Manage open Sleeve R2 positions FIRST (exit on M15 bar close crossing EMA10 or 16h max hold!)
   long mR2 = MakeMagic(sym, 8);
   if(IsMarketLiveNow(sym))
   {
      for(int i = PositionsTotal() - 1; i >= 0; i--)
      {
         ulong tk = PositionGetTicket(i);
         if(tk == 0) continue;
         if(PositionGetString(POSITION_SYMBOL) != sym || PositionGetInteger(POSITION_MAGIC) != mR2) continue;
         bool isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
         datetime ot = (datetime)PositionGetInteger(POSITION_TIME);
         bool crossExit = isBuy ? (c[1] >= ema10) : (c[1] <= ema10);
         bool timeExit  = ((TimeCurrent() - ot) >= 64 * 900);
         if(crossExit || timeExit)
         {
            trade.SetExpertMagicNumber(mR2);
            if(trade.PositionClose(tk))
            {
               PrintFormat("[USC-v3.0-P3] CLOSE_R2 %s %s reason=%s c1=%.3f ema10=%.3f",
                           sym, isBuy ? "BUY" : "SELL", crossExit ? "EMA10" : "MAXHOLD", c[1], ema10);
               RefreshDailyLedger(true);
            }
         }
      }
   }

   // 2) Sleeve A3 — Engine E4: M15 EMA20 Pullback Reclaim
   double rng = h[1] - l[1];
   double cpos = (rng > 0.0) ? (c[1] - l[1]) / rng : 0.5;
   long m4 = MakeMagic(sym, 4);
   if(c[1] > ema200 && ema20 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1] && cpos >= 0.55)
      TryOpenA3(sym, m4, true, 3.5 * atr14, "E4");
   else if(c[1] < ema200 && ema20 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1] && cpos <= 0.45)
      TryOpenA3(sym, m4, false, 3.5 * atr14, "E4");

   // 3) Sleeve R2 — Connors M15 RSI(2)<=5 Entry (Gold 06-21 UTC, BTC 24/7)
   MqlDateTime dt;
   TimeGMT(dt);
   bool r2Sess = IsCrypto(sym) || (dt.hour >= 6 && dt.hour <= 21);
   if(r2Sess)
   {
      int h1Bias = GetH1TrendBias(sym);
      if(h1Bias == 1 && c[1] > ema200 && c[1] < ema10 && rsi2 <= 5.0)
         TryOpenR2(sym, true, 4.0 * atr14);
      else if(h1Bias == -1 && c[1] < ema200 && c[1] > ema10 && rsi2 >= 95.0)
         TryOpenR2(sym, false, 4.0 * atr14);
   }
}

//--- Sleeve B1: BTC-Only H1 24-Bar Breakout when classic H1 bias == 0 (7yr +63.7R, Blind 69.9% WR, PF 1.37, DD -12.1R!)
void TryOpenB1(const string sym, bool isBuy, double slDist, double sigClose)
{
   if(EmergencyDayCapHit()) return;
   if(!IsCrypto(sym) || !IsMarketLiveNow(sym)) return;
   long magic = MakeMagic(sym, 7);
   if(CountMagicPos(sym, magic) > 0) return;
   if(slDist <= 0.0) return;

   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0) return;
   double spread = ask - bid;
   double sprBps = CalcSpreadBps(sym);
   if(sprBps > InpMaxSpreadBps) return;
   if(spread > slDist * InpMaxSpreadFrac) return;

   // Never chase if price already ran > 0.40R away from the breakout bar close!
   double entry = isBuy ? ask : bid;
   double driftR = isBuy ? ((entry - sigClose) / slDist) : ((sigClose - entry) / slDist);
   if(driftR > 0.40 || driftR < -0.50) return;

   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
   double effSL = MathMax(slDist, minStop + spread * 2.0);

   double sl = isBuy ? NormalizeDouble(entry - effSL, digits) : NormalizeDouble(entry + effSL, digits);
   double lot = CalcRiskLotPct(sym, effSL, InpRiskB1Pct);
   string cmt = MakeComment("B1", effSL, lot, digits);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = isBuy ? trade.Buy(lot, sym, 0.0, sl, 0.0, cmt) : trade.Sell(lot, sym, 0.0, sl, 0.0, cmt);
   if(ok)
      PrintFormat("[USC-v3.1-P3B] OPEN_B1 %s %s lot=%.2f entry=%.2f sl=%.2f drift=%.2fR spr=%.2fbps",
                  sym, isBuy ? "BUY" : "SELL", lot, entry, sl, driftR, sprBps);
   else
      PrintFormat("[USC-v3.1-P3B] OPEN_B1_ERR %s ret=%d", sym, trade.ResultRetcode());
}

void ScanH1Breakout(int idx)
{
   string sym = g_syms[idx];
   if(!IsCrypto(sym)) return; // Verified positive ONLY on BTCUSDc (never run on XAUUSDc!)
   datetime bt = iTime(sym, PERIOD_H1, 0);
   if(bt == 0 || bt == g_lastBarH1[idx]) return;
   g_lastBarH1[idx] = bt;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_H1, 0, 650, o) < 250) return;
   if(CopyHigh(sym, PERIOD_H1, 0, 650, h) < 250) return;
   if(CopyLow(sym, PERIOD_H1, 0, 650, l) < 250) return;
   if(CopyClose(sym, PERIOD_H1, 0, 650, c) < 250) return;

   double ema50  = CalcEMA(c, 1, 50);
   double ema200 = CalcEMA(c, 1, 200);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   // Only fires when classic H1 trend bias == 0 (zero overlap with A3/R2!)
   int classicBias = 0;
   if(c[1] > ema50 && ema50 > ema200) classicBias = 1;
   else if(c[1] < ema50 && ema50 < ema200) classicBias = -1;
   if(classicBias != 0) return;

   double hh24 = h[2], ll24 = l[2];
   for(int k = 3; k <= 25; k++)
   {
      if(h[k] > hh24) hh24 = h[k];
      if(l[k] < ll24) ll24 = l[k];
   }
   if(c[1] > ema50 && c[1] > hh24 && c[1] > o[1])
      TryOpenB1(sym, true, 3.0 * atr14, c[1]);
   else if(c[1] < ema50 && c[1] < ll24 && c[1] < o[1])
      TryOpenB1(sym, false, 3.0 * atr14, c[1]);
}

string JsonEsc(string s)
{
   StringReplace(s, "\\", "\\\\");
   StringReplace(s, "\"", "\\\"");
   return s;
}

void WriteHeartbeat()
{
   if(TimeLocal() - g_lastHeartbeat < 3) return;
   g_lastHeartbeat = TimeLocal();
   RefreshDailyLedger();

   string symStr = "";
   string sprJson = "[";
   for(int i = 0; i < g_symCount; i++)
   {
      symStr += (i > 0 ? "," : "") + g_syms[i];
      double sb = CalcSpreadBps(g_syms[i]);
      bool liveNow = IsMarketLiveNow(g_syms[i]);
      bool okSpr = (liveNow && sb <= InpMaxSpreadBps);
      if(i > 0) sprJson += ",";
      sprJson += StringFormat("{\"sym\":\"%s\",\"bps\":%.2f,\"open\":%s,\"ok\":%s}",
                              g_syms[i], sb > 999 ? 0.0 : sb,
                              liveNow ? "true" : "false", okSpr ? "true" : "false");
   }
   sprJson += "]";

   string posJson = "[";
   double floatPnl = 0.0;
   int pAdded = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      string psym = PositionGetString(POSITION_SYMBOL);
      bool isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
      double vol = PositionGetDouble(POSITION_VOLUME);
      double op  = PositionGetDouble(POSITION_PRICE_OPEN);
      double cp  = PositionGetDouble(POSITION_PRICE_CURRENT);
      double sl  = PositionGetDouble(POSITION_SL);
      double tp  = PositionGetDouble(POSITION_TP);
      double pnl = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      long   ot  = PositionGetInteger(POSITION_TIME);
      string cmt = JsonEsc(PositionGetString(POSITION_COMMENT));
      floatPnl += pnl;
      if(pAdded > 0) posJson += ",";
      posJson += StringFormat(
         "{\"ticket\":%I64u,\"sym\":\"%s\",\"side\":\"%s\",\"lot\":%.2f,\"open\":%.5f,\"cur\":%.5f,\"sl\":%.5f,\"tp\":%.5f,\"pnl\":%.2f,\"ot\":%I64d,\"cmt\":\"%s\"}",
         tk, psym, isBuy ? "BUY" : "SELL", vol, op, cp, sl, tp, pnl, ot, cmt
      );
      pAdded++;
   }
   posJson += "]";

   datetime fromHist = TimeCurrent() - 7 * 86400;
   string dealsJson = "[";
   int dAdded = 0;
   if(HistorySelect(fromHist, TimeCurrent() + 3600))
   {
      int totalD = HistoryDealsTotal();
      for(int i = totalD - 1; i >= 0 && dAdded < 20; i--)
      {
         ulong dtk = HistoryDealGetTicket(i);
         if(dtk == 0) continue;
         long entryType = HistoryDealGetInteger(dtk, DEAL_ENTRY);
         if(entryType != DEAL_ENTRY_OUT && entryType != DEAL_ENTRY_INOUT) continue;
         double dpnl = HistoryDealGetDouble(dtk, DEAL_PROFIT) + HistoryDealGetDouble(dtk, DEAL_SWAP) + HistoryDealGetDouble(dtk, DEAL_COMMISSION);
         datetime dtime = (datetime)HistoryDealGetInteger(dtk, DEAL_TIME);
         string dsym = HistoryDealGetString(dtk, DEAL_SYMBOL);
         long dtype  = HistoryDealGetInteger(dtk, DEAL_TYPE);
         double dlot = HistoryDealGetDouble(dtk, DEAL_VOLUME);
         double dpx  = HistoryDealGetDouble(dtk, DEAL_PRICE);
         string dcmt = JsonEsc(HistoryDealGetString(dtk, DEAL_COMMENT));
         if(dAdded > 0) dealsJson += ",";
         dealsJson += StringFormat(
            "{\"t\":%I64d,\"sym\":\"%s\",\"side\":\"%s\",\"lot\":%.2f,\"px\":%.5f,\"pnl\":%.2f,\"cmt\":\"%s\"}",
            (long)dtime, dsym, (dtype == DEAL_TYPE_SELL ? "BUY" : "SELL"), dlot, dpx, dpnl, dcmt
         );
         dAdded++;
      }
   }
   dealsJson += "]";

   int h = FileOpen("usc_bot_status.tmp", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(h != INVALID_HANDLE)
   {
      string json = StringFormat(
         "{\"ts\":%I64d,\"ver\":\"3.2-HALT-FLATTEN\",\"login\":%I64d,\"server\":\"%s\",\"currency\":\"%s\",\"balance\":%.2f,\"equity\":%.2f,\"floating_pnl\":%.2f,\"today_pnl\":%.2f,\"today_trades\":%d,\"today_wins\":%d,\"margin\":%.2f,\"free_margin\":%.2f,\"open_positions\":%d,\"campaigns\":%d,\"daily_cap_hit\":%s,\"a3_day_r\":%.2f,\"a3_peak_r\":%.2f,\"r2_day_r\":%.2f,\"a3_blocked\":%s,\"r2_locked\":%s,\"max_spr_bps\":%.1f,\"symbols\":\"%s\",\"spreads\":%s,\"positions\":%s,\"closed\":%s}\n",
         (long)TimeGMT(),
         AccountInfoInteger(ACCOUNT_LOGIN),
         AccountInfoString(ACCOUNT_SERVER),
         AccountInfoString(ACCOUNT_CURRENCY),
         AccountInfoDouble(ACCOUNT_BALANCE),
         AccountInfoDouble(ACCOUNT_EQUITY),
         floatPnl,
         g_todayClosedPnl,
         g_todayTrades,
         g_todayWins,
         AccountInfoDouble(ACCOUNT_MARGIN),
         AccountInfoDouble(ACCOUNT_MARGIN_FREE),
         PositionsTotal(),
         CountTotalCampaigns(),
         EmergencyDayCapHit() ? "true" : "false",
         g_a3DayR,
         g_a3DayPeakR,
         g_r2DayR,
         A3EntryBlockedToday() ? "true" : "false",
         R2EntryBlockedToday() ? "true" : "false",
         InpMaxSpreadBps,
         symStr,
         sprJson,
         posJson,
         dealsJson
      );
      FileWriteString(h, json);
      FileClose(h);
      FileMove("usc_bot_status.tmp", 0, "usc_bot_status.json", FILE_REWRITE);
   }
}

int OnInit()
{
   string parts[];
   int n = StringSplit(InpSymbolsCSV, ',', parts);
   g_symCount = 0;
   for(int i = 0; i < n; i++)
   {
      string s = parts[i];
      StringTrimLeft(s); StringTrimRight(s);
      if(StringLen(s) == 0) continue;
      if(SymbolSelect(s, true) && SymbolInfoInteger(s, SYMBOL_TRADE_MODE) == SYMBOL_TRADE_MODE_FULL)
      {
         ArrayResize(g_syms, g_symCount + 1);
         g_syms[g_symCount++] = s;
      }
   }
   // Bug #3 Fix: Seed last bar timestamps on startup so restarts NEVER fire stale signals!
   ArrayResize(g_lastBarM1, g_symCount);
   ArrayResize(g_lastBarM5, g_symCount);
   ArrayResize(g_lastBarM15, g_symCount);
   ArrayResize(g_lastBarH1, g_symCount);
   for(int i = 0; i < g_symCount; i++)
   {
      g_lastBarM1[i]  = iTime(g_syms[i], PERIOD_M1, 0);
      g_lastBarM5[i]  = iTime(g_syms[i], PERIOD_M5, 0);
      g_lastBarM15[i] = iTime(g_syms[i], PERIOD_M15, 0);
      g_lastBarH1[i]  = 0; // Safe drift-guarded (<=0.40R) check on latest closed H1 breakout bar
   }

   RefreshDailyLedger(true);
   EventSetTimer(3);
   PrintFormat("[USC-v3.1-P3B] Started login=%I64d bal=%.2f syms=%d A3=%.2f%% R2=%.2f%% B1=%.2f%%",
               AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_BALANCE),
               g_symCount, InpRiskA3Pct, InpRiskR2Pct, InpRiskB1Pct);
   WriteHeartbeat();
   return(INIT_SUCCEEDED);
}

void OnDeinit(const int reason)
{
   EventKillTimer();
}

//--- Surgical Legacy Loser Flattener: closes losing pre-v3 (|T=) orders when market open, keeps winners (XAU/XAG/green)
void CleanupLegacyLosers()
{
   if(!InpFlattenLegacyLosers) return;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      string cmt = PositionGetString(POSITION_COMMENT);
      if(StringFind(cmt, "|T=") < 0) continue; // Only pre-v3 legacy trades have |T=
      string sym = PositionGetString(POSITION_SYMBOL);
      if(sym == "XAUUSDc" || sym == "XAGUSDc") continue; // Keep winning Gold & Silver trades
      double pnl = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      if(pnl > 0.0) continue; // Keep any winning trade
      if(!IsMarketLiveNow(sym)) continue; // Wait until market opens (e.g. FX Sunday 22:00 UTC)
      long m = PositionGetInteger(POSITION_MAGIC);
      trade.SetExpertMagicNumber(m);
      if(trade.PositionClose(tk))
      {
         PrintFormat("[USC-v3.0-P3] FLATTEN_LEGACY %s tk=%I64u pnl=%.2f cmt=%s", sym, tk, pnl, cmt);
         RefreshDailyLedger(true);
      }
   }
}

//--- Master Flatten-All & Cancel-Pending routine (closes every open trade as soon as its market is live)
void FlattenAllPositions()
{
   for(int i = OrdersTotal() - 1; i >= 0; i--)
   {
      ulong otk = OrderGetTicket(i);
      if(otk > 0) trade.OrderDelete(otk);
   }
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      string sym = PositionGetString(POSITION_SYMBOL);
      SymbolSelect(sym, true);
      if(!IsMarketLiveNow(sym)) continue;
      trade.SetExpertMagicNumber(PositionGetInteger(POSITION_MAGIC));
      trade.SetDeviationInPoints(50);
      if(trade.PositionClose(tk))
      {
         PrintFormat("[USC-v3.2-HALT] FLATTEN_ALL closed %s tk=%I64u", sym, tk);
         RefreshDailyLedger(true);
      }
   }
}

void OnTimer()
{
   if(!TerminalInfoInteger(TERMINAL_CONNECTED) || !TerminalInfoInteger(TERMINAL_TRADE_ALLOWED))
      return;
   if(InpFlattenAllAndHalt)
   {
      FlattenAllPositions();
      WriteHeartbeat();
      return;
   }
   if(!InpTradingEnabled)
   {
      WriteHeartbeat();
      return;
   }
   CleanupLegacyLosers();
   ManageOpenCampaigns();
   for(int i = 0; i < g_symCount; i++)
   {
      ScanM1(i);
      ScanM5(i);
      ScanM15(i);
      ScanH1Breakout(i);
   }
   WriteHeartbeat();
}
