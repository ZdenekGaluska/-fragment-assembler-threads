#ifndef __PROGTEST__
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <climits>
#include <cfloat>
#include <cassert>
#include <cmath>
#include <iostream>
#include <iomanip>
#include <algorithm>
#include <numeric>
#include <vector>
#include <set>
#include <list>
#include <map>
#include <unordered_set>
#include <unordered_map>
#include <queue>
#include <stack>
#include <deque>
#include <memory>
#include <functional>
#include <thread>
#include <mutex>
#include <atomic>
#include <chrono>
#include <compare>
#include <condition_variable>
#include <span>
#include <optional>
#include "progtest_solver.h"
#include "sample_tester.h"
#endif /* __PROGTEST__ */

class CSentinelHacker
{
  public:
    static bool                        seqSolve                                ( const std::vector<uint64_t>         & fragments,
                                                                                 CBigInt                             & res );
    void                               addTransmitter                          ( ATransmitter                          x );
    void                               addReceiver                             ( AReceiver                             x );
    void                               addFragment                             ( uint64_t                              x );
    void                               start                                   ( unsigned                              thrCount );
    void                               stop                                    ();

  private:

    void                               receiverThread                          ( AReceiver receiver );
    void                               workerThread                            ();
    void                               transmitterThread                       ( ATransmitter transmitter );


    struct SolveTask {
      AMsgSerializer serializer;
      int remaining;
    };

    struct Result {
      uint32_t msgID;
      CBigInt  count;
      bool     success;
    };

    struct PendingMsg {
      uint64_t expectedFragCnt;
      std::vector<uint64_t> fragments;
    };

    std::vector<AReceiver> receivers;
    std::vector<ATransmitter>  transmitters;

    std::map<uint64_t, PendingMsg> pending_fragments;
    std::mutex pending_fragmentsMutex;

    std::set<uint64_t> processed_ids;
    std::set<uint64_t> invalid_ids;

    std::queue<std::vector<uint64_t>> readyQueue;
    std::mutex readyMutex;
    std::condition_variable readyCv;

    std::queue<SolveTask> solveQueue;
    std::mutex solveMutex;

    std::vector<std::thread>  workerThreads;
    std::vector<std::thread>  receiverThreads;
    std::vector<std::thread>  transmitterThreads;

    AMsgSerializer currentSerializer;
    std::mutex serializerMutex;
    std::condition_variable resultCv;

    std::queue<Result> resultQueue;
    std::mutex resultMutex;

    bool stopping = false;
    bool allDone = false;

};

// TODO: CSentinelHacker implementation goes here
bool CSentinelHacker::seqSolve(const std::vector<uint64_t>& fragments, CBigInt& res) {
  if (fragments.empty()) {
      return false;
  }
  uint64_t fragCnt = (fragments[0] >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;
  for (auto& frag : fragments) {
    if (((frag >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT) != fragCnt) return false;
  }
  if (fragments.size() != fragCnt + 1) return false;

  bool found = false;
  CBigInt maxResult;

  auto serializer = createMsgSerializer();

  serializer->addProblem(
      fragments,

      [&](uint32_t msgID, const uint8_t* bits, size_t bitLen) {
          CBigInt count = countExpressions(bits, bitLen);
          if (!found || count > maxResult) {
              maxResult = count;
              found = true;
          }
      },

      [](uint32_t msgID) {}
  );

  serializer->solve();

  if (found) {
    res = maxResult;
    return true;
  }
  return false;
}


void CSentinelHacker::addTransmitter(ATransmitter x) {
  transmitters.push_back(x);
}


void CSentinelHacker::addReceiver(AReceiver x) {
  receivers.push_back(x);
}


void CSentinelHacker::receiverThread(AReceiver receiver) {
  uint64_t fragment;
  while (receiver->recv(fragment)) {
    uint64_t msgID = fragment >> SHIFT_MSG_ID;
    uint64_t fragCnt = (fragment >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;

    bool isCompleted = false;
    std::vector<uint64_t> completeMsg;

    {
      std::unique_lock<std::mutex> lock(pending_fragmentsMutex);

      if(pending_fragments.contains(msgID)) {

        if(pending_fragments[msgID].expectedFragCnt != fragCnt) {
          invalid_ids.insert(msgID);
          pending_fragments.erase(msgID);
        }
      }
      else{
        pending_fragments[msgID].expectedFragCnt = fragCnt;
      }

      if (processed_ids.count(msgID) > 0 || invalid_ids.count(msgID) > 0) {
        continue;
      }
      
      pending_fragments[msgID].fragments.push_back(fragment);

      if (pending_fragments[msgID].fragments.size() == fragCnt + 1) {
        isCompleted = true;
        completeMsg = std::move(pending_fragments[msgID].fragments);
        pending_fragments.erase(msgID);
        processed_ids.insert(msgID);

      }
    }

    if (isCompleted) {
      std::unique_lock<std::mutex> lock(readyMutex);
      readyQueue.push(std::move(completeMsg));
      readyCv.notify_one();
    }
  }
}


void CSentinelHacker::addFragment(uint64_t x) {
   uint64_t fragment = x;
    uint64_t msgID = fragment >> SHIFT_MSG_ID;
    uint64_t fragCnt = (fragment >> SHIFT_FRAGMENT_CNT) & MASK_FRAGMENT_CNT;

    bool isCompleted = false;
    std::vector<uint64_t> completeMsg;

    {
      std::unique_lock<std::mutex> lock(pending_fragmentsMutex);

      if(pending_fragments.contains(msgID)) {

        if(pending_fragments[msgID].expectedFragCnt != fragCnt) {
          invalid_ids.insert(msgID);
          pending_fragments.erase(msgID);
        }
      }
      else{

        pending_fragments[msgID].expectedFragCnt = fragCnt;
      }

      if (processed_ids.count(msgID) > 0 || invalid_ids.count(msgID) > 0) {
        return;
      }
      
      pending_fragments[msgID].fragments.push_back(fragment);

      if (pending_fragments[msgID].fragments.size() == fragCnt + 1) {
        isCompleted = true;
        completeMsg = std::move(pending_fragments[msgID].fragments);
        pending_fragments.erase(msgID);
        processed_ids.insert(msgID);

      }
      else if(pending_fragments[msgID].fragments.size() > fragCnt + 1) {
        pending_fragments.erase(msgID);
        invalid_ids.insert(msgID);
      }
    }
    if (isCompleted) {
      std::unique_lock<std::mutex> lock(readyMutex);
      readyQueue.push(std::move(completeMsg));
      readyCv.notify_one();
    }
}


void CSentinelHacker::workerThread() {
    while(1) {
        std::vector<uint64_t> fragments;
        {
            std::unique_lock<std::mutex> lock(readyMutex);
            while(readyQueue.empty() && !stopping) readyCv.wait(lock);
            if (stopping && readyQueue.empty()) break;
            fragments = std::move(readyQueue.front());
            readyQueue.pop();
        }

        auto found = std::make_shared<bool>(false);
        auto maxResult = std::make_shared<CBigInt>();
        auto mtx = std::make_shared<std::mutex>();
        AMsgSerializer toAdd = nullptr;
        {
          std::unique_lock<std::mutex> lock(serializerMutex);
          uint32_t actualMsgID = (uint32_t)(fragments[0] >> SHIFT_MSG_ID);

          currentSerializer->addProblem(fragments,
              [found, maxResult, mtx](uint32_t msgID, const uint8_t* bits, size_t bitLen) {
                  CBigInt currentResult = countExpressions(bits, bitLen);
                  std::lock_guard<std::mutex> lg(*mtx);
                  if(!*found || *maxResult < currentResult) {
                      *maxResult = currentResult;
                      *found = true;
                  }
              },
              [found, maxResult, mtx, actualMsgID, this](uint32_t) {
                  std::lock_guard<std::mutex> lg(*mtx);
                  std::unique_lock<std::mutex> rlock(resultMutex);
                  resultQueue.push({actualMsgID, *maxResult, *found});
                  resultCv.notify_one();
              }
          );
            if(!currentSerializer->hasFreeCapacity()) {
                toAdd = currentSerializer;
                currentSerializer = createMsgSerializer();
            }
        }

        if(toAdd) {
            std::unique_lock<std::mutex> slock(solveMutex);
            solveQueue.push({toAdd, (int)toAdd->totalThreads()});
        }

        AMsgSerializer toSolve = nullptr;
        {
            std::unique_lock<std::mutex> slock(solveMutex);
            if(!solveQueue.empty()) {
                solveQueue.front().remaining--;
                toSolve = solveQueue.front().serializer;
                if(solveQueue.front().remaining == 0) {
                    solveQueue.pop();
                }
            }
        }
        if(toSolve) {
            toSolve->solve();
        }
    }

    AMsgSerializer toAdd = nullptr;
    {
        std::unique_lock<std::mutex> lock(serializerMutex);
        if(currentSerializer != nullptr) {
            toAdd = currentSerializer;
            currentSerializer = nullptr;
        }
    }
    if(toAdd) {
        std::unique_lock<std::mutex> slock(solveMutex);
        solveQueue.push({toAdd, (int)toAdd->totalThreads()});
    }

    AMsgSerializer toSolve = nullptr;
    {
        std::unique_lock<std::mutex> slock(solveMutex);
        if(!solveQueue.empty()) {
            solveQueue.front().remaining--;
            toSolve = solveQueue.front().serializer;
            if(solveQueue.front().remaining == 0) {
                solveQueue.pop();
            }
        }
    }
    if(toSolve) {
        toSolve->solve();
    }
}

void CSentinelHacker::transmitterThread(ATransmitter transmitter) {
  
  while(1) {
    Result result;
    {
      std::unique_lock<std::mutex> lock(resultMutex);

      while (resultQueue.empty() && !allDone) {
        resultCv.wait(lock);
      }

      {
        if (resultQueue.empty() && allDone) break;
      }

      result = std::move(resultQueue.front());
      resultQueue.pop();
    }

    if (result.success) {
      transmitter->send(result.msgID, result.count);
    }
    else {
      transmitter->incomplete(result.msgID);
    }
  }
}

void CSentinelHacker::start(unsigned thrCount) {
  stopping = false;
  allDone = false;
  receiverThreads.clear();
  workerThreads.clear();
  transmitterThreads.clear();
  pending_fragments.clear();
  processed_ids.clear();
  invalid_ids.clear();
  while(!readyQueue.empty()) readyQueue.pop();
  while(!solveQueue.empty()) solveQueue.pop();
  while(!resultQueue.empty()) resultQueue.pop();
  currentSerializer = createMsgSerializer();

  for (auto& recv : receivers) {
    receiverThreads.emplace_back(&CSentinelHacker::receiverThread, this, recv);
  }

  for (unsigned i = 0; i < thrCount; i++) {
    workerThreads.emplace_back(&CSentinelHacker::workerThread, this);
  }

  for (auto& recv : transmitters) {
    transmitterThreads.emplace_back(&CSentinelHacker::transmitterThread, this, recv);
  }
}

void CSentinelHacker::stop() {
  for(auto& recv : receiverThreads) {
    recv.join();
  }

  {
    std::unique_lock<std::mutex> lock(readyMutex);
    stopping = true;
    readyCv.notify_all();
  }
  
  {
    std::unique_lock<std::mutex> lock(resultMutex);
    resultCv.notify_all();
  }

  for(auto& work : workerThreads) {
    work.join();
  }

  {
  std::unique_lock<std::mutex> lock(resultMutex);
  allDone = true;
  resultCv.notify_all();
  }
  for(auto& tran : transmitterThreads) {
    tran.join();
  }

  for(auto& id : invalid_ids) {
      transmitters[0]->incomplete((uint32_t)id);
  }
  for(auto& [id, msg] : pending_fragments) {
      transmitters[0]->incomplete((uint32_t)id);
  }

}
//-------------------------------------------------------------------------------------------------------------------------------------------------------------
#ifndef __PROGTEST__
int                                    main                                    ()
{
  using namespace std::placeholders;

  msgSerializerLimits ( 100, 1, 1, 1, 1 ); // friendly CMsgSerializer instances in sequential tests
  for ( const auto & x : g_TestSets )
  {
    CBigInt res;
    assert ( CSentinelHacker::seqSolve ( x . m_Fragments, res ) );
    assert ( CBigInt ( x . m_Result ) == res );
  }
  msgSerializerLimits ( 4, 3, 5, 2, 2 ); // more exciting boundaries for real runs

  CSentinelHacker test;
  auto            trans = std::make_shared<CExampleTransmitter> ();
  AReceiver       recv  = std::make_shared<CExampleReceiver> ( std::initializer_list<uint64_t> { 0x508e000072ba, 0x508a000004a1, 0x788a0000058c, 0x246700000092 } );

  test . addTransmitter ( trans );
  test . addReceiver ( recv );
  test . start ( 3 );

  static std::initializer_list<uint64_t> t1Data = { 0x247300061fa2, 0x246d00003977, 0x5c8e000029aa, 0x5c890000009b };
  std::thread t1 ( fragmentSender, std::bind ( &CSentinelHacker::addFragment, &test, _1 ), t1Data );

  static std::initializer_list<uint64_t> t2Data = { 0x788d000036c6, 0x788e00002ab0, 0x508a0000036c, 0x246b00000e2b };
  std::thread t2 ( fragmentSender, bind ( &CSentinelHacker::addFragment, &test, _1 ), t2Data );
  fragmentSender ( std::bind ( &CSentinelHacker::addFragment, &test, _1 ), std::initializer_list<uint64_t> { 0x508d0000007f, 0x5c8b00000aab, 0x788e00007d7d, 0x508d00002f0b, 0x7893000e6648, 0x5c8f00009f2d } );
  t1 . join ();
  t2 . join ();
  test . stop ();
  assert ( trans -> totalSent () == 2 );
  assert ( trans -> totalIncomplete () == 2 );

  
  return EXIT_SUCCESS;
}
#endif /* __PROGTEST__ */
