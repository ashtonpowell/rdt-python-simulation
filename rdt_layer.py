from segment import Segment


# #################################################################################################################### #
# RDTLayer                                                                                                             #
#                                                                                                                      #
# Description:                                                                                                         #
# The reliable data transfer (RDT) layer is used as a communication layer to resolve issues over an unreliable         #
# channel.                                                                                                             #
#                                                                                                                      #
#                                                                                                                      #
# Notes:                                                                                                               #
# This file is meant to be changed.                                                                                    #
#                                                                                                                      #
#                                                                                                                      #
# #################################################################################################################### #
class BufferFrame:
    def __init__(self):
        self.data = ''               
        self.seqnum = None           
        self.sent = False
        self.acked = False
        self.startIteration = 0

    def setData(self, seqnum: int, data: str):
        self.seqnum = seqnum
        self.data = data

    def getData(self) -> str:
        return self.data

    def setSent(self, iteration: int):
        self.sent = True
        self.startIteration = iteration

    def setAcked(self) -> None:
        self.acked = True

    def isAcked(self) -> bool:
        return self.acked

    def isTimedOut(self, currentIteration: int, timeoutIter: int) -> bool:
        return self.sent and not self.acked and (currentIteration - self.startIteration >= timeoutIter)

class Buffer:
    def __init__(self):
        self.buffer = []

    def getLen(self) -> int:
        return len(self.buffer)

    def clear(self) -> None:
        self.buffer.clear()

    def addFrames(self, count: int) -> None:
        for _ in range(count):
            self.buffer.append(BufferFrame())

    def remAcked(self) -> None:
        # remove all acked frames from front
        while self.buffer and self.buffer[0].isAcked():
            self.buffer.pop(0)

    def __iter__(self):
        return iter(self.buffer)

    
class RDTLayer(object):
    # ################################################################################################################ #
    # Class Scope Variables                                                                                            #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    DATA_LENGTH = 4                   # characters per packet
    FLOW_CONTROL_WIN_SIZE = 15        # characters in flow-control window
    PIPELINE_SIZE = FLOW_CONTROL_WIN_SIZE // DATA_LENGTH
    TIMEOUT_ITERATIONS = 1            # retransmit after this many iterations
    # Add items as needed

    # ################################################################################################################ #
    # __init__()                                                                                                       #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def __init__(self):
        self.sendChannel = None
        self.receiveChannel = None
        self.dataToSend = ''
        self.dataPointer = 0
        self.gbnBuffer = Buffer()
        self.dataReceived = ''
        self.currentIteration = 0

    # ################################################################################################################ #
    # setSendChannel()                                                                                                 #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the unreliable sending lower-layer channel                                                 #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setSendChannel(self, channel):
        self.sendChannel = channel

    # ################################################################################################################ #
    # setReceiveChannel()                                                                                              #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the unreliable receiving lower-layer channel                                               #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setReceiveChannel(self, channel):
        self.receiveChannel = channel

    # ################################################################################################################ #
    # setDataToSend()                                                                                                  #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to set the string data to send                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def setDataToSend(self,data):
        self.dataToSend = data
 

    # ################################################################################################################ #
    # getDataReceived()                                                                                                #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Called by main to get the currently received and buffered string data, in order                                  #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def getDataReceived(self):
        # ############################################################################################################ #
        # Identify the data that has been received...

        # print('getDataReceived(): Complete this...')

        # ############################################################################################################ #
        return self.dataReceived

    # ################################################################################################################ #
    # processData()                                                                                                    #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # "timeslice". Called by main once per iteration                                                                   #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processData(self):
        self.currentIteration += 1
        self.processSend()
        self.processReceiveAndSendRespond()

    # ################################################################################################################ #
    # processSend()                                                                                                    #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Manages Segment sending tasks                                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processSend(self):
        # Only processSend if client
        if not self.dataToSend:
            return

        # Handle incoming ACKs
        for seg in self.receiveChannel.receive():
            if seg.acknum != -1:
                ack = seg.acknum

                # Mark all frames with seqnum < ack as acked
                for frame in self.gbnBuffer:
                    if frame.seqnum is not None and frame.seqnum < ack:
                        frame.setAcked()

        # Slide window
        self.gbnBuffer.remAcked()

        # If window empty or all last window frames acked, load new frames
        buffer_empty = (self.gbnBuffer.getLen() == 0)
        all_acked = True
        if not buffer_empty:
            for frame in self.gbnBuffer:
                if not frame.isAcked():
                    all_acked = False
                    break
        
        # Clear buffer for next pipeline
        if buffer_empty or all_acked:
            self.gbnBuffer.clear()

            # Fill pipeline
            for _ in range(self.PIPELINE_SIZE):
                if self.dataPointer >= len(self.dataToSend):
                    break

                seq = self.dataPointer
                payload = self.dataToSend[seq:seq + self.DATA_LENGTH]

                # create frame
                frame = BufferFrame()
                frame.setData(seq, payload)

                # send segment
                seg = Segment()
                seg.setData(seq, payload)
                seg.setStartIteration(self.currentIteration)
                print(f"Sending seg: {seg.to_string()}")
                self.sendChannel.send(seg)
                frame.setSent(self.currentIteration)
                self.gbnBuffer.buffer.append(frame)
                self.dataPointer += len(payload)

        else:
            # Check if any unacked frame timed out and resend
            timed_out = False
            for frame in self.gbnBuffer:
                if frame.isTimedOut(self.currentIteration, self.TIMEOUT_ITERATIONS):
                    timed_out = True
                    break

            if timed_out:
                for frame in self.gbnBuffer:
                    if not frame.isAcked():
                        seg = Segment()
                        seg.setData(frame.seqnum, frame.getData())
                        seg.setStartIteration(self.currentIteration)
                        print(f"Timeout, resending seg: {seg.to_string()}")
                        self.sendChannel.send(seg)
                        frame.setSent(self.currentIteration)

    # ################################################################################################################ #
    # processReceive()                                                                                                 #
    #                                                                                                                  #
    # Description:                                                                                                     #
    # Manages Segment receive tasks                                                                                    #
    #                                                                                                                  #
    #                                                                                                                  #
    # ################################################################################################################ #
    def processReceiveAndSendRespond(self):
        # Only respond if server
        if self.dataToSend:
            return
        
        # Process incoming data
        for seg in self.receiveChannel.receive():
            # drop corrupt segments
            if not seg.checkChecksum():
                continue

            # data segment
            if seg.seqnum != -1:
                seq = seg.seqnum
                payload = seg.payload
                # in-order delivery only
                if seq == len(self.dataReceived):
                    self.dataReceived += payload
        
                # send cumulative ACK = next expected seq index
                acknum = len(self.dataReceived)
                ackseg = Segment()
                ackseg.setAck(acknum)
                ackseg.setStartIteration(self.currentIteration)
                print(f"Sending ACK: {ackseg.to_string()}")
                self.sendChannel.send(ackseg)
