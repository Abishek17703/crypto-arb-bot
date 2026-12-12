//+------------------------------------------------------------------+
//|                                      Exness_USC_MultiEngine.mq5  |
//|  High-Win-Rate Multi-Asset Risk-Free Pyramid EA (Exness USC v2.2)|
//|  - Restart-safe 60% partial TP + green SL lock at +0.65R         |
//|  - Proper 650-bar SMA-seeded EMA(200) convergence (<0.01% err)   |
//|  - Broker-ledger persistent 2% UTC daily loss cap                |
//|  - Deterministic permanent symbol magic numbers + safe <=24c cmt |
//|  - Live spread calculator (<=6 bps & <=10-12% SL) + weekend W1   |
//+------------------------------------------------------------------+
#property strict
#property version   "2.20"

#include <Trade\Trade.mqh>

input double InpRiskPct        = 0.25;   // Equalized risk per trade (% equity, ~24 USC)
input double InpMinLot         = 0.01;   // Minimum lot floor
input double InpMaxLot         = 0.25;   // Hard safety lot cap during proving phase
input int    InpMaxPyrAdds     = 2;      // Max risk-free house-money pyramid adds
input double InpDailyLossPct   = 2.0;    // Persistent UTC daily equity loss cap (%)
input double InpMaxSpreadFrac  = 0.10;   // Strict spread guard (<= 10% of SL distance)
input double InpMaxSpreadBps   = 6.0;    // Hard spread calculator cap (<= 6.0 bps)
input int    InpMaxCampaigns   = 6;      // Max simultaneous uncorrelated trend campaigns
input int    InpMaxWkndScps    = 2;      // Max simultaneous weekend W1 crypto scalps
input int    InpMagicBase      = 880000; // Base magic number
input string InpSymbolsCSV     = "XAUUSDc,BTCUSDc,USDJPYc,GBPUSDc,XAGUSDc,ETHUSDc,SOLUSDc,XRPUSDc,LTCUSDc,BCHUSDc,BNBUSDc";

CTrade trade;

string   g_syms[];
int      g_symCount = 0;
datetime g_lastBarM1[];
datetime g_lastBarM5[];
datetime g_lastBarM15[];
datetime g_lastBarH1[];
datetime g_lastHeartbeat = 0;
datetime g_lastDayPnlTs  = 0;
double   g_cachedTodayPnl = 0.0;

//--- Track tickets that already took +0.65R partial TP in this session (plus SL-green check across restarts!)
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

//--- Permanent deterministic symbol slot (0..89) — immune to InpSymbolsCSV ordering changes!
int SymSlot(const string sym)
{
   if(sym == "XAUUSDc") return 1;
   if(sym == "BTCUSDc") return 2;
   if(sym == "USDJPYc") return 3;
   if(sym == "GBPUSDc") return 4;
   if(sym == "XAGUSDc") return 5;
   if(sym == "ETHUSDc") return 6;
   if(sym == "SOLUSDc") return 7;
   if(sym == "XRPUSDc") return 8;
   if(sym == "LTCUSDc") return 9;
   if(sym == "BCHUSDc") return 10;
   if(sym == "BNBUSDc") return 11;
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

//--- Format compact comment guaranteed <= 26 chars (never truncated by MT5 31-char limit!)
string MakeComment(const string tag, double rDist, double tDist, int digits)
{
   int dec = MathMin(digits, 5);
   if(rDist >= 100.0) dec = MathMin(dec, 2);
   else if(rDist >= 1.0) dec = MathMin(dec, 3);
   string rStr = DoubleToString(rDist, dec);
   string tStr = DoubleToString(tDist, dec);
   return StringFormat("%s|R=%s|T=%s", tag, rStr, tStr);
}

//--- Normalize volume to symbol step/min/max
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

//--- Equalized risk sizing (~0.25% equity per trade)
double CalcRiskLot(const string sym, double slDist)
{
   double eq = AccountInfoDouble(ACCOUNT_EQUITY);
   double riskAmt = eq * (InpRiskPct / 100.0);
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
   return (StringFind(sym, "BTC") >= 0 || StringFind(sym, "ETH") >= 0 ||
           StringFind(sym, "SOL") >= 0 || StringFind(sym, "XRP") >= 0 ||
           StringFind(sym, "LTC") >= 0 || StringFind(sym, "BCH") >= 0 ||
           StringFind(sym, "BNB") >= 0);
}

double CalcSpreadBps(const string sym)
{
   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   if(bid <= 0.0 || ask <= 0.0 || ask < bid) return 9999.0;
   double mid = 0.5 * (bid + ask);
   return ((ask - bid) / mid) * 10000.0;
}

bool IsWeekendUTC()
{
   MqlDateTime dt;
   TimeGMT(dt);
   return (dt.day_of_week == 6 || (dt.day_of_week == 0 && dt.hour < 22) || (dt.day_of_week == 5 && dt.hour >= 21));
}

bool IsMarketLiveNow(const string sym)
{
   if(SymbolInfoInteger(sym, SYMBOL_TRADE_MODE) != SYMBOL_TRADE_MODE_FULL) return false;
   datetime lastTick = (datetime)SymbolInfoInteger(sym, SYMBOL_TIME);
   if(lastTick <= 0) return false;
   return ((TimeCurrent() - lastTick) <= 180);
}

bool IsMetal(const string sym)
{
   return (StringFind(sym, "XAU") >= 0 || StringFind(sym, "XAG") >= 0);
}

int ClusterId(const string sym)
{
   if(IsCrypto(sym)) return 1;
   if(IsMetal(sym))  return 2;
   return 0;
}

double CalcSMA(const double &c[], int shift, int period)
{
   if(ArraySize(c) < shift + period) return 0.0;
   double s = 0.0;
   for(int i = shift; i < shift + period; i++) s += c[i];
   return s / period;
}

//--- SMA-seeded EMA (converges to <0.01% accuracy when >= 3x period bars supplied!)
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
   int start = MathMin(n - 2, shift + period * 6);
   if(start <= shift + period) return 50.0;
   double avgG = 0.0, avgL = 0.0;
   for(int i = start; i > start - period; i--)
   {
      double d = c[i - 1] - c[i];
      if(d > 0) avgG += d; else avgL -= d;
   }
   avgG /= period;
   avgL /= period;
   for(int i = start - period; i > shift; i--)
   {
      double d = c[i - 1] - c[i];
      double g = (d > 0) ? d : 0.0;
      double lo = (d < 0) ? -d : 0.0;
      avgG = (avgG * (period - 1) + g) / period;
      avgL = (avgL * (period - 1) + lo) / period;
   }
   if(avgL <= 1e-12) return 100.0;
   double rs = avgG / avgL;
   return 100.0 - (100.0 / (1.0 + rs));
}

bool CalcSupertrendDirs(const double &h[], const double &l[], const double &c[], int &dir1, int &dir2)
{
   int n = ArraySize(c);
   if(n < 120) return false;
   int start = 100;
   double prevUpper = 0.0, prevLower = 0.0;
   int prevDir = 1;
   dir1 = 0; dir2 = 0;
   for(int i = start; i >= 1; i--)
   {
      double atr = CalcATR(h, l, c, i, 10);
      if(atr <= 0.0) continue;
      double hl2 = 0.5 * (h[i] + l[i]);
      double basicU = hl2 + 3.0 * atr;
      double basicL = hl2 - 3.0 * atr;
      double finalU = (prevUpper == 0.0 || basicU < prevUpper || c[i + 1] > prevUpper) ? basicU : prevUpper;
      double finalL = (prevLower == 0.0 || basicL > prevLower || c[i + 1] < prevLower) ? basicL : prevLower;
      int curDir = prevDir;
      if(prevDir == -1 && c[i] > finalU) curDir = 1;
      else if(prevDir == 1 && c[i] < finalL) curDir = -1;
      if(i == 2) dir2 = curDir;
      if(i == 1) dir1 = curDir;
      prevUpper = finalU;
      prevLower = finalL;
      prevDir = curDir;
   }
   return (dir1 != 0 && dir2 != 0);
}

//--- H1 trend direction filter using 650 bars so EMA(200) is fully converged!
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

int CountSymbolPositions(const string sym)
{
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      if(PositionGetString(POSITION_SYMBOL) == sym) cnt++;
   }
   return cnt;
}

int CountClusterPositions(int cid)
{
   if(cid == 0) return 0;
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m < InpMagicBase || m >= InpMagicBase + 10000) continue;
      if(ClusterId(PositionGetString(POSITION_SYMBOL)) == cid) cnt++;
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

int CountWeekendScalps()
{
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      long m = PositionGetInteger(POSITION_MAGIC);
      if(m >= InpMagicBase && m < InpMagicBase + 10000 && (m % 100) == 9) cnt++;
   }
   return cnt;
}

//--- Persistent UTC daily closed PnL directly from broker deal ledger (survives restarts!)
double GetTodayClosedPnL()
{
   if(TimeLocal() - g_lastDayPnlTs < 15) return g_cachedTodayPnl;
   g_lastDayPnlTs = TimeLocal();
   MqlDateTime dt;
   TimeGMT(dt);
   dt.hour = 0; dt.min = 0; dt.sec = 0;
   datetime dayStart = StructToTime(dt);
   double pnl = 0.0;
   if(HistorySelect(dayStart, TimeCurrent() + 3600))
   {
      int totalD = HistoryDealsTotal();
      for(int i = totalD - 1; i >= 0; i--)
      {
         ulong dtk = HistoryDealGetTicket(i);
         if(dtk == 0) continue;
         long entryType = HistoryDealGetInteger(dtk, DEAL_ENTRY);
         if(entryType != DEAL_ENTRY_OUT && entryType != DEAL_ENTRY_INOUT) continue;
         if((datetime)HistoryDealGetInteger(dtk, DEAL_TIME) >= dayStart)
            pnl += HistoryDealGetDouble(dtk, DEAL_PROFIT) +
                   HistoryDealGetDouble(dtk, DEAL_SWAP) +
                   HistoryDealGetDouble(dtk, DEAL_COMMISSION);
      }
   }
   g_cachedTodayPnl = pnl;
   return pnl;
}

//--- Restart-proof 2% UTC daily equity loss cap
bool DailyLossCapHit()
{
   double bal = AccountInfoDouble(ACCOUNT_BALANCE);
   double eq  = AccountInfoDouble(ACCOUNT_EQUITY);
   if(bal <= 0.0 || eq <= 0.0) return false;
   double dayStartBal = bal - GetTodayClosedPnL();
   if(dayStartBal <= 0.0) dayStartBal = bal;
   double ddPct = (dayStartBal - eq) / dayStartBal * 100.0;
   return (ddPct >= InpDailyLossPct);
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

void TryOpenEntry(const string sym, long magic, bool isBuy, double slDist, double trailDist, const string tag)
{
   if(DailyLossCapHit()) return;
   if(WeekendEntryBlocked(sym)) return;
   if(!IsMarketLiveNow(sym)) return;
   if(CountSymbolPositions(sym) > 0) return;
   int cid = ClusterId(sym);
   if(cid > 0 && CountClusterPositions(cid) > 0) return;
   if(CountTotalCampaigns() >= InpMaxCampaigns) return;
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
   double lot = CalcRiskLot(sym, effSL);
   string cmt = MakeComment(tag, effSL, trailDist, digits);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = isBuy ? trade.Buy(lot, sym, 0.0, sl, 0.0, cmt) : trade.Sell(lot, sym, 0.0, sl, 0.0, cmt);
   if(ok)
      PrintFormat("[USC-v2.2] OPEN %s %s %s lot=%.2f entry=%.5f sl=%.5f spr=%.2fbps (%.1f%% of R)",
                  tag, sym, isBuy ? "BUY" : "SELL", lot, entry, sl, sprBps, (spread / effSL) * 100.0);
   else
      PrintFormat("[USC-v2.2] OPEN_ERR %s %s ret=%d", tag, sym, trade.ResultRetcode());
}

bool ParseRT(const string cmt, double &rVal, double &tVal)
{
   int pr = StringFind(cmt, "|R=");
   int pt = StringFind(cmt, "|T=");
   if(pr < 0 || pt < 0 || pt <= pr) return false;
   rVal = StringToDouble(StringSubstr(cmt, pr + 3, pt - (pr + 3)));
   tVal = StringToDouble(StringSubstr(cmt, pt + 3));
   return (rVal > 0.0 && tVal > 0.0);
}

//--- Restart-safe High-WR Exit Manager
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
      double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
      double bid = SymbolInfoDouble(sym, SYMBOL_BID);
      double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
      double vmin = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
      double vstp = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
      if(bid <= 0.0 || ask <= 0.0) continue;
      if(vstp <= 0.0) vstp = 0.01;

      ulong  baseTicket = 0;
      datetime earliestTime = LONG_MAX;
      double baseEntry = 0.0, baseSL = 0.0, rDist = 0.0, tDist = 0.0, baseVol = 0.0;
      bool   isBuy = true;
      int    posCount = 0;
      string baseTag = "EA";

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
            baseEntry = PositionGetDouble(POSITION_PRICE_OPEN);
            baseSL    = PositionGetDouble(POSITION_SL);
            baseVol   = PositionGetDouble(POSITION_VOLUME);
            isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
            string cmt = PositionGetString(POSITION_COMMENT);
            int pSep = StringFind(cmt, "|");
            if(pSep > 0) baseTag = StringSubstr(cmt, 0, pSep);
            ParseRT(cmt, rDist, tDist);
         }
      }
      if(baseTicket == 0 || rDist <= 0.0) continue;

      double curPx = isBuy ? bid : ask;
      double gainR = isBuy ? (curPx - baseEntry) / rDist : (baseEntry - curPx) / rDist;

      // Restart-safe check: if SL is ALREADY locked in profit, +0.65R partial already ran!
      bool alreadyGreenLocked = (baseSL > 0.0) && (isBuy ? (baseSL > baseEntry) : (baseSL < baseEntry));
      if(alreadyGreenLocked) MarkPartialDone(baseTicket);

      // STEP 0 (HIGH-WR LOCK AT +0.65R): Take 60% partial profit ONCE if splittable!
      if(gainR >= 0.65 && posCount == 1 && !IsPartialDone(baseTicket) && !alreadyGreenLocked)
      {
         if(baseVol >= vmin * 2.0 - 1e-9)
         {
            double closeVol = MathFloor((baseVol * 0.60) / vstp + 1e-9) * vstp;
            closeVol = MathMax(vmin, MathMin(closeVol, baseVol - vmin));
            closeVol = NormalizeDouble(closeVol, 2);
            if(closeVol >= vmin && (baseVol - closeVol) >= vmin - 1e-9)
            {
               trade.SetExpertMagicNumber(magic);
               if(trade.PositionClosePartial(baseTicket, closeVol))
               {
                  MarkPartialDone(baseTicket);
                  PrintFormat("[USC-v2.2] PARTIAL60 %s closed %.2f of %.2f at +%.2fR (WIN LOCKED!)",
                              sym, closeVol, baseVol, gainR);
               }
            }
         }
         else
         {
            MarkPartialDone(baseTicket);
         }
      }

      double targetSL = 0.0;
      int desiredPos = 1;
      bool allowPyr = (baseTag != "W1");

      if(gainR >= 1.90)      { targetSL = isBuy ? baseEntry + 1.25 * rDist : baseEntry - 1.25 * rDist; desiredPos = allowPyr ? MathMin(1 + InpMaxPyrAdds, 3) : 1; }
      else if(gainR >= 1.15) { targetSL = isBuy ? baseEntry + 0.55 * rDist : baseEntry - 0.55 * rDist; desiredPos = allowPyr ? MathMin(1 + InpMaxPyrAdds, 2) : 1; }
      else if(gainR >= 0.65) { targetSL = isBuy ? baseEntry + 0.18 * rDist : baseEntry - 0.18 * rDist; desiredPos = 1; }

      if(gainR >= 0.85 && tDist > 0.0)
      {
         double trailSL = isBuy ? (curPx - tDist) : (curPx + tDist);
         if(isBuy) targetSL = MathMax(targetSL, trailSL);
         else      targetSL = (targetSL == 0.0) ? trailSL : MathMin(targetSL, trailSL);
      }

      if(targetSL > 0.0)
      {
         double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
         if(isBuy)  targetSL = MathMin(targetSL, bid - minStop - pt * 5);
         else       targetSL = MathMax(targetSL, ask + minStop + pt * 5);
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

         if(posCount < desiredPos && !DailyLossCapHit())
         {
            double spread = ask - bid;
            if(spread <= rDist * InpMaxSpreadFrac && CalcSpreadBps(sym) <= InpMaxSpreadBps)
            {
               double addLot = NormLot(sym, MathMax(vmin, baseVol * 0.50));
               string pTag = StringFormat("%sP%d", baseTag, posCount);
               string cmt = MakeComment(pTag, rDist, tDist, digits);
               trade.SetExpertMagicNumber(magic);
               trade.SetDeviationInPoints(30);
               bool ok = isBuy ? trade.Buy(addLot, sym, 0.0, targetSL, 0.0, cmt)
                               : trade.Sell(addLot, sym, 0.0, targetSL, 0.0, cmt);
               if(ok)
                  PrintFormat("[USC-v2.2] PYRAMID#%d %s %s %s lot=%.2f gain=%.2fR lockSL=%.5f",
                              posCount, baseTag, sym, isBuy ? "BUY" : "SELL", addLot, gainR, targetSL);
            }
         }
      }
   }
}

int CountMagicOnly(const string sym, long magic)
{
   int cnt = 0;
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      if(PositionGetTicket(i) == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) == sym && PositionGetInteger(POSITION_MAGIC) == magic) cnt++;
   }
   return cnt;
}

//--- Weekend Low-Spread Crypto Small-Movement Engine (W1: M5 Bollinger + RSI5 Range Reclaim)
void ScanWeekendM5(int idx)
{
   if(!IsWeekendUTC()) return;
   string sym = g_syms[idx];
   if(!IsCrypto(sym) || !IsMarketLiveNow(sym)) return;

   datetime bt = iTime(sym, PERIOD_M5, 0);
   if(bt == 0 || bt == g_lastBarM5[idx]) return;
   g_lastBarM5[idx] = bt;

   if(DailyLossCapHit()) return;
   if(CountWeekendScalps() >= InpMaxWkndScps) return;
   long magic = MakeMagic(sym, 9);
   if(CountMagicOnly(sym, magic) > 0) return;

   double sprBps = CalcSpreadBps(sym);
   if(sprBps > InpMaxSpreadBps) return;

   double o[], h[], l[], c[];
   ArraySetAsSeries(o, true); ArraySetAsSeries(h, true);
   ArraySetAsSeries(l, true); ArraySetAsSeries(c, true);
   if(CopyOpen(sym, PERIOD_M5, 0, 80, o) < 60) return;
   if(CopyHigh(sym, PERIOD_M5, 0, 80, h) < 60) return;
   if(CopyLow(sym, PERIOD_M5, 0, 80, l) < 60) return;
   if(CopyClose(sym, PERIOD_M5, 0, 80, c) < 60) return;

   double sma20 = CalcSMA(c, 1, 20);
   double var20 = 0.0;
   for(int i = 1; i <= 20; i++) { double d = c[i] - sma20; var20 += d * d; }
   double sd20 = MathSqrt(var20 / 20.0);
   double atr14 = CalcATR(h, l, c, 1, 14);
   double rsiPrev = CalcRSI(c, 2, 5);
   if(atr14 <= 0.0 || sd20 <= 0.0) return;

   double lowerBB = sma20 - 1.9 * sd20;
   double upperBB = sma20 + 1.9 * sd20;
   double slDist  = MathMax(2.4 * atr14, sd20 * 1.4);
   double bid = SymbolInfoDouble(sym, SYMBOL_BID);
   double ask = SymbolInfoDouble(sym, SYMBOL_ASK);
   double spread = ask - bid;
   if(spread > slDist * 0.12) return;

   double rng = h[1] - l[1];
   if(rng <= 0.0) return;
   double cpos = (c[1] - l[1]) / rng;
   bool sigBuy  = ((l[1] <= lowerBB || l[2] <= lowerBB) && rsiPrev <= 24.0 && c[1] > o[1] && cpos >= 0.55);
   bool sigSell = ((h[1] >= upperBB || h[2] >= upperBB) && rsiPrev >= 76.0 && c[1] < o[1] && cpos <= 0.45);
   if(!sigBuy && !sigSell) return;

   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minStop = (double)SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL) * pt;
   double effSL = MathMax(slDist, minStop + spread * 2.0);
   double entry = sigBuy ? ask : bid;
   double sl = sigBuy ? NormalizeDouble(entry - effSL, digits) : NormalizeDouble(entry + effSL, digits);
   double tp = sigBuy ? NormalizeDouble(entry + 1.15 * effSL, digits) : NormalizeDouble(entry - 1.15 * effSL, digits);
   double lot = CalcRiskLot(sym, effSL);
   string cmt = MakeComment("W1", effSL, 1.8 * atr14, digits);

   trade.SetExpertMagicNumber(magic);
   trade.SetDeviationInPoints(30);
   bool ok = sigBuy ? trade.Buy(lot, sym, 0.0, sl, tp, cmt) : trade.Sell(lot, sym, 0.0, sl, tp, cmt);
   if(ok)
      PrintFormat("[USC-v2.2] WEEKEND W1 %s %s lot=%.2f spr=%.2fbps (%.1f%% of R) sl=%.2f tp=%.2f",
                  sym, sigBuy ? "BUY" : "SELL", lot, sprBps, (spread / effSL) * 100.0, sl, tp);
}

//--- Engine 1: M1 Lon/NY RSI(5) Dip Reclaim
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
   double closePos = (c[1] - l[1]) / rng;
   long magic = MakeMagic(sym, 1);

   if(c[1] > sma1440 && sma240 > sma1440 && rsiPrev <= 25.0 &&
      c[1] > o[1] && c[1] > h[2] && closePos >= 0.60)
      TryOpenEntry(sym, magic, true, 16.0 * atr14, 24.0 * atr14, "E1");
   else if(c[1] < sma1440 && sma240 < sma1440 && rsiPrev >= 75.0 &&
           c[1] < o[1] && c[1] < l[2] && closePos <= 0.40)
      TryOpenEntry(sym, magic, false, 16.0 * atr14, 24.0 * atr14, "E1");
}

//--- Engines 2 & 3: M15 Supertrend Flip + M15 EMA20 Pullback Reclaim (650-bar converged EMA200!)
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

   double ema200 = CalcEMA(c, 1, 200);
   double ema20  = CalcEMA(c, 1, 20);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   int d1 = 0, d2 = 0;
   if(CalcSupertrendDirs(h, l, c, d1, d2))
   {
      long m3 = MakeMagic(sym, 3);
      if(d2 == -1 && d1 == 1 && c[1] > ema200)
         TryOpenEntry(sym, m3, true, 3.5 * atr14, 4.5 * atr14, "E3");
      else if(d2 == 1 && d1 == -1 && c[1] < ema200)
         TryOpenEntry(sym, m3, false, 3.5 * atr14, 4.5 * atr14, "E3");
   }

   double rng = h[1] - l[1];
   double cpos = (rng > 0.0) ? (c[1] - l[1]) / rng : 0.5;
   long m4 = MakeMagic(sym, 4);
   if(c[1] > ema200 && ema20 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1] && cpos >= 0.55)
      TryOpenEntry(sym, m4, true, 3.5 * atr14, 4.5 * atr14, "E4");
   else if(c[1] < ema200 && ema20 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1] && cpos <= 0.45)
      TryOpenEntry(sym, m4, false, 3.5 * atr14, 4.5 * atr14, "E4");
}

//--- Engine 4: H1 EMA20 Pullback Reclaim (650-bar converged EMA200!)
void ScanH1(int idx)
{
   string sym = g_syms[idx];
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

   double ema200 = CalcEMA(c, 1, 200);
   double ema20  = CalcEMA(c, 1, 20);
   double atr14  = CalcATR(h, l, c, 1, 14);
   if(atr14 <= 0.0 || ema200 <= 0.0) return;

   long m7 = MakeMagic(sym, 7);
   if(c[1] > ema200 && ema20 > ema200 && l[1] <= ema20 && c[1] > ema20 && c[1] > o[1])
      TryOpenEntry(sym, m7, true, 3.0 * atr14, 4.0 * atr14, "M6");
   else if(c[1] < ema200 && ema20 < ema200 && h[1] >= ema20 && c[1] < ema20 && c[1] < o[1])
      TryOpenEntry(sym, m7, false, 3.0 * atr14, 4.0 * atr14, "M6");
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

   MqlDateTime dtNow;
   TimeGMT(dtNow);
   dtNow.hour = 0; dtNow.min = 0; dtNow.sec = 0;
   datetime dayStart = StructToTime(dtNow);
   datetime fromHist = TimeCurrent() - 7 * 86400;
   double todayPnl = 0.0;
   int todayTrades = 0, todayWins = 0;
   string dealsJson = "[";
   int dAdded = 0;
   if(HistorySelect(fromHist, TimeCurrent() + 3600))
   {
      int totalD = HistoryDealsTotal();
      for(int i = totalD - 1; i >= 0; i--)
      {
         ulong dtk = HistoryDealGetTicket(i);
         if(dtk == 0) continue;
         long entryType = HistoryDealGetInteger(dtk, DEAL_ENTRY);
         if(entryType != DEAL_ENTRY_OUT && entryType != DEAL_ENTRY_INOUT) continue;
         double dpnl = HistoryDealGetDouble(dtk, DEAL_PROFIT) + HistoryDealGetDouble(dtk, DEAL_SWAP) + HistoryDealGetDouble(dtk, DEAL_COMMISSION);
         datetime dtime = (datetime)HistoryDealGetInteger(dtk, DEAL_TIME);
         if(dtime >= dayStart)
         {
            todayPnl += dpnl;
            todayTrades++;
            if(dpnl > 0.0) todayWins++;
         }
         if(dAdded < 20)
         {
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
   }
   dealsJson += "]";

   int h = FileOpen("usc_bot_status.tmp", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(h != INVALID_HANDLE)
   {
      string json = StringFormat(
         "{\"ts\":%I64d,\"ver\":\"2.2-Clean\",\"login\":%I64d,\"server\":\"%s\",\"currency\":\"%s\",\"balance\":%.2f,\"equity\":%.2f,\"floating_pnl\":%.2f,\"today_pnl\":%.2f,\"today_trades\":%d,\"today_wins\":%d,\"margin\":%.2f,\"free_margin\":%.2f,\"open_positions\":%d,\"campaigns\":%d,\"daily_cap_hit\":%s,\"max_spr_bps\":%.1f,\"symbols\":\"%s\",\"spreads\":%s,\"positions\":%s,\"closed\":%s}\n",
         (long)TimeGMT(),
         AccountInfoInteger(ACCOUNT_LOGIN),
         AccountInfoString(ACCOUNT_SERVER),
         AccountInfoString(ACCOUNT_CURRENCY),
         AccountInfoDouble(ACCOUNT_BALANCE),
         AccountInfoDouble(ACCOUNT_EQUITY),
         floatPnl,
         todayPnl,
         todayTrades,
         todayWins,
         AccountInfoDouble(ACCOUNT_MARGIN),
         AccountInfoDouble(ACCOUNT_MARGIN_FREE),
         PositionsTotal(),
         CountTotalCampaigns(),
         DailyLossCapHit() ? "true" : "false",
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
   ArrayResize(g_lastBarM1, g_symCount);  ArrayInitialize(g_lastBarM1, 0);
   ArrayResize(g_lastBarM5, g_symCount);  ArrayInitialize(g_lastBarM5, 0);
   ArrayResize(g_lastBarM15, g_symCount); ArrayInitialize(g_lastBarM15, 0);
   ArrayResize(g_lastBarH1, g_symCount);  ArrayInitialize(g_lastBarH1, 0);

   EventSetTimer(3);
   PrintFormat("[USC-v2.2] Clean EA started login=%I64d bal=%.2f syms=%d risk=%.2f%%",
               AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_BALANCE),
               g_symCount, InpRiskPct);
   WriteHeartbeat();
   return(INIT_SUCCEEDED);
}

void OnDeinit(const int reason)
{
   EventKillTimer();
}

void OnTimer()
{
   if(!TerminalInfoInteger(TERMINAL_CONNECTED) || !TerminalInfoInteger(TERMINAL_TRADE_ALLOWED))
      return;
   ManageOpenCampaigns();
   for(int i = 0; i < g_symCount; i++)
   {
      ScanWeekendM5(i);
      ScanM1(i);
      ScanM15(i);
      ScanH1(i);
   }
   WriteHeartbeat();
}
